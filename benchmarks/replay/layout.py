"""Measure PostgreSQL catalog overhead and a partitioned occurrence/membership prototype."""
import argparse
import json
import subprocess

from run import database, docker


def sql(container, statement):
    return subprocess.check_output(["docker", "exec","-i",container,"psql","-X","-A","-t","-q",
                                    "-v","ON_ERROR_STOP=1","-U","postgres"],input=statement,text=True).strip()


def measure(count, shared, overlap):
    with database("postgres") as (_, container):
        sql(container, """
            CREATE TABLE definitions(id bigint PRIMARY KEY);
            CREATE TABLE samples(stage text, elapsed_ms double precision, locks integer);
            CREATE PROCEDURE build(n integer, shared boolean, overlap boolean)
            LANGUAGE plpgsql AS $$
            DECLARE i integer; t timestamptz; lock_count integer; query text; first_height integer;
            BEGIN
            FOR i IN 1..n LOOP
                t := clock_timestamp();
                INSERT INTO definitions VALUES(i);
                IF NOT shared THEN
                    EXECUTE format('CREATE TABLE m_%s(tx bytea, log_index bigint, height bigint, hash bytea, tx_index bigint,
                        generation bigint, emitter bytea, p0 bytea, p1 bytea, p2 numeric, PRIMARY KEY(tx,log_index))',i);
                    EXECUTE format('CREATE INDEX ON m_%s(height,log_index,tx)',i);
                END IF;
                lock_count := NULL;
                IF i=1 OR i%100=0 THEN
                    SELECT count(*) INTO lock_count FROM pg_locks WHERE pid=pg_backend_pid();
                END IF;
                INSERT INTO samples VALUES('create',1000*extract(epoch from clock_timestamp()-t),lock_count);
                first_height := CASE WHEN overlap THEN 0 ELSE i*10 END;
                IF shared THEN
                    IF i=1 OR NOT overlap THEN
                        INSERT INTO occurrences SELECT 1,h,0,sha256(int8send(h)),sha256(int8send(h)),0,
                        decode(repeat('11',20),'hex'),decode(repeat('22',20),'hex'),decode(repeat('33',20),'hex'),h
                        FROM generate_series(first_height::bigint+1,first_height::bigint+10) h;
                    END IF;
                    INSERT INTO membership SELECT i,1,h,0 FROM generate_series(first_height+1,first_height+10) h;
                ELSE
                    EXECUTE format('INSERT INTO m_%s SELECT sha256(int8send(h)),0,h,sha256(int8send(h)),0,0,
                        decode(repeat(''11'',20),''hex''),decode(repeat(''22'',20),''hex''),decode(repeat(''33'',20),''hex''),h
                        FROM generate_series($1::bigint+1,$1::bigint+10) h',i) USING first_height;
                END IF;
                COMMIT;
            END LOOP;
            END $$;
            CREATE PROCEDURE retire(n integer, shared boolean)
            LANGUAGE plpgsql AS $$
            DECLARE i integer; t timestamptz;
            BEGIN
            FOR i IN 1..n LOOP
                t := clock_timestamp();
                DELETE FROM definitions WHERE id=i;
                IF shared THEN
                    DELETE FROM membership WHERE monitor=i;
                ELSE
                    EXECUTE format('DROP TABLE m_%s',i);
                END IF;
                INSERT INTO samples VALUES('drop',1000*extract(epoch from clock_timestamp()-t),NULL);
                COMMIT;
            END LOOP;
            END $$;
        """)
        if shared:
            sql(container,"""
                CREATE TABLE occurrences(chain bigint,height bigint,log_index bigint,tx bytea,hash bytea,tx_index bigint,
                emitter bytea,p0 bytea,p1 bytea,p2 numeric,PRIMARY KEY(chain,height,log_index)) PARTITION BY HASH(chain,height);
                CREATE TABLE membership(monitor bigint,chain bigint,height bigint,log_index bigint,
                PRIMARY KEY(monitor,height,log_index)) PARTITION BY HASH(monitor);
                DO $$ BEGIN FOR i IN 0..15 LOOP
                    EXECUTE format('CREATE TABLE o_%s PARTITION OF occurrences FOR VALUES WITH (MODULUS 16,REMAINDER %s)',i,i);
                    EXECUTE format('CREATE TABLE b_%s PARTITION OF membership FOR VALUES WITH (MODULUS 16,REMAINDER %s)',i,i);
                END LOOP; END $$;
            """)
        lsn = sql(container,"select pg_current_wal_insert_lsn();")
        size = int(sql(container,"select pg_database_size(current_database());"))
        sql(container,f"CALL build({count},{shared},{overlap});")
        wal = int(sql(container,f"select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{lsn}');"))
        added = int(sql(container,"select pg_database_size(current_database());")) - size
        relations = int(sql(container,"select count(*) from pg_class where relnamespace='public'::regnamespace;"))
        query = (f"SELECT o.tx,o.height,o.p2 FROM membership m JOIN occurrences o USING(chain,height,log_index) "
                 f"WHERE m.monitor={count} ORDER BY m.height DESC LIMIT 10" if shared else
                 f"SELECT tx,height,p2 FROM m_{count} ORDER BY height DESC LIMIT 10")
        plan = json.loads(sql(container,"EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+query))
        sql(container,f"CALL retire({count},{shared});")
        stats = json.loads(sql(container,"""select json_agg(row_to_json(s)) from (select stage,
            percentile_cont(0.5) within group(order by elapsed_ms) p50_ms,
            percentile_cont(0.95) within group(order by elapsed_ms) p95_ms,max(locks) sampled_max_locks
            from samples group by stage order by stage) s;"""))
        return dict(monitors=count,layout="shared" if shared else "per-monitor",overlap=overlap,
                    associations=count*10,relation_count=relations,wal_bytes=wal,
                    incremental_db_bytes_per_association=round(added/(count*10),2),
                    ddl_timings=stats,plan=plan)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--counts",nargs="+",type=int,default=[100,1000,10000])
    parser.add_argument("--disjoint",action="store_true")
    args = parser.parse_args()
    for n in args.counts:
        for shared in (False, True):
            print(json.dumps(measure(n,shared,not args.disjoint),separators=(",",":")),flush=True)
