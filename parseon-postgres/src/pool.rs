use parseon_core::Url;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

pub async fn connect(storage_url: &Url) -> anyhow::Result<PgPool> {
    let pool = PgPoolOptions::new().connect(storage_url.as_str()).await?;
    verify_upgrade(&pool).await?;
    sqlx::migrate!("./src/migrations").run(&pool).await?;
    tracing::info!("PostgreSQL migrations applied");
    Ok(pool)
}

async fn verify_upgrade(pool: &PgPool) -> anyhow::Result<()> {
    const RESET: &str = "upgrade stopped: migration 20260101000010 resets legacy data; export the old database and rebuild in a fresh database";
    let (registry, versioned): (bool, bool) = sqlx::query_as(
        "SELECT to_regclass('monitors') IS NOT NULL, to_regclass('_sqlx_migrations') IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    anyhow::ensure!(
        !registry || versioned,
        "unversioned monitor schema; export the database before upgrading"
    );
    if versioned {
        let typed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM _sqlx_migrations WHERE version=20260101000010 AND success)").fetch_one(pool).await?;
        if typed {
            return Ok(());
        }
    }
    if registry {
        let populated: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM monitors)").fetch_one(pool).await?;
        anyhow::ensure!(!populated, RESET);
    }
    sqlx::query(
        "DO $check$
        DECLARE
            legacy RECORD;
            populated BOOLEAN;
        BEGIN
            FOR legacy IN SELECT schemaname, tablename FROM pg_tables
                WHERE schemaname = current_schema() AND tablename ~ '^monitor_[0-9]+_results$'
            LOOP
                EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I.%I)', legacy.schemaname, legacy.tablename) INTO populated;
                IF populated THEN RAISE EXCEPTION 'upgrade stopped: legacy result table % contains data; export before upgrading', legacy.tablename; END IF;
            END LOOP;
        END $check$"
    ).execute(pool).await?;
    Ok(())
}
