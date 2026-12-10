use async_trait::async_trait;
use parseon_core::B256;
use parseon_core::ports::sink::{
    DeadLetter, Delivery, DeliveryOutcome, Outbox, OutboxConfig, SinkBatch,
};
use sqlx::{PgConnection, Row};

use crate::PostgresStorage;

pub(super) async fn enqueue(
    conn: &mut PgConnection,
    config: OutboxConfig,
    batch: &SinkBatch,
) -> anyhow::Result<()> {
    let destination = config.destination.to_string();
    let subscription = format!("{destination}-{}-{}", batch.chain_id, batch.monitor_id);
    let bytes = i64::try_from(serde_json::to_vec(batch)?.len())?;
    let monitor_id = parseon_core::MonitorId::new(batch.monitor_id)?;
    let retention = || parseon_core::ports::sink::RetentionExceeded {
        monitor_id,
        block_number: batch.block_number,
    };
    anyhow::ensure!(bytes <= config.max_pending_bytes, retention());
    let sequence: Option<i64> = sqlx::query_scalar(
        "INSERT INTO delivery_subscriptions(subscription, destination, published, pending_bytes)
         VALUES ($1, $2, 1, $3) ON CONFLICT(subscription) DO UPDATE SET
         published = delivery_subscriptions.published + 1,
         pending_bytes = delivery_subscriptions.pending_bytes + $3
         WHERE delivery_subscriptions.pending_bytes <= $4 - $3 RETURNING published",
    )
    .bind(&subscription)
    .bind(destination)
    .bind(bytes)
    .bind(config.max_pending_bytes)
    .fetch_optional(&mut *conn)
    .await?;
    let sequence = sequence.ok_or_else(retention)?;
    sqlx::query("INSERT INTO delivery_jobs(subscription, sequence, payload, size_bytes) VALUES ($1,$2,$3,$4)")
        .bind(subscription).bind(sequence).bind(sqlx::types::Json(batch)).bind(bytes).execute(conn).await?;
    Ok(())
}

#[async_trait]
impl Outbox for PostgresStorage {
    async fn status(
        &self,
        destination: B256,
    ) -> anyhow::Result<parseon_core::ports::sink::OutboxStatus> {
        let row = sqlx::query("SELECT coalesce(sum(s.published-s.acknowledged),0)::bigint AS pending, coalesce(sum(s.pending_bytes),0)::bigint AS bytes,
            count(*) FILTER (WHERE s.dead) AS blocked, min(j.enqueued_at) AS oldest
            FROM delivery_subscriptions s LEFT JOIN delivery_jobs j ON j.subscription=s.subscription AND j.sequence=s.acknowledged+1 WHERE s.destination=$1")
            .bind(destination.to_string()).fetch_one(&self.pool).await?;
        Ok(parseon_core::ports::sink::OutboxStatus {
            pending_deliveries: row.try_get("pending")?,
            pending_bytes: row.try_get("bytes")?,
            blocked_subscriptions: row.try_get("blocked")?,
            oldest_enqueued_at: row.try_get("oldest")?,
        })
    }

    async fn claim(&self, destination: B256) -> anyhow::Result<Option<Delivery>> {
        let row = sqlx::query(
            "WITH next AS (
                SELECT subscription FROM delivery_subscriptions WHERE destination=$1 AND NOT dead
                    AND acknowledged < published AND available_at <= clock_timestamp()
                ORDER BY available_at, subscription FOR UPDATE SKIP LOCKED LIMIT 1
             ), claimed AS (
                UPDATE delivery_subscriptions s SET lease=lease+1, attempts=attempts+1,
                    available_at=clock_timestamp()+interval '45 seconds'
                FROM next WHERE s.subscription=next.subscription RETURNING s.*
             ) SELECT s.subscription, j.sequence, s.lease, s.attempts, j.payload
               FROM claimed s JOIN delivery_jobs j ON j.subscription=s.subscription AND j.sequence=s.acknowledged+1"
        ).bind(destination.to_string()).fetch_optional(&self.pool).await?;
        row.map(|r| {
            Ok(Delivery {
                subscription: r.try_get("subscription")?,
                sequence: r.try_get("sequence")?,
                lease: r.try_get("lease")?,
                attempts: r.try_get("attempts")?,
                payload: r.try_get::<sqlx::types::Json<SinkBatch>, _>("payload")?.0,
            })
        })
        .transpose()
    }

    async fn finish(&self, job: &Delivery, outcome: DeliveryOutcome) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        let acknowledged = matches!(outcome, DeliveryOutcome::Acknowledged);
        let delay = match outcome {
            DeliveryOutcome::Retry { delay_seconds } => delay_seconds,
            _ => 0,
        };
        let count = sqlx::query(
            "UPDATE delivery_subscriptions s SET
                acknowledged=CASE WHEN $4 THEN j.sequence ELSE acknowledged END,
                pending_bytes=pending_bytes-CASE WHEN $4 THEN j.size_bytes ELSE 0 END,
                attempts=CASE WHEN $4 THEN 0 ELSE attempts END, dead=($5::integer IS NOT NULL), http_status=$5,
                available_at=clock_timestamp()+$6::integer*interval '1 second', lease=lease+1
             FROM delivery_jobs j WHERE s.subscription=$1 AND s.lease=$2 AND j.sequence=$3
                AND j.subscription=s.subscription AND j.sequence=s.acknowledged+1",
        )
        .bind(&job.subscription)
        .bind(job.lease)
        .bind(job.sequence)
        .bind(acknowledged)
        .bind(match outcome { DeliveryOutcome::Dead { status } => Some(i32::from(status)), _ => None })
        .bind(delay)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if count == 1 && acknowledged {
            sqlx::query("DELETE FROM delivery_jobs WHERE subscription=$1 AND sequence=$2")
                .bind(&job.subscription)
                .bind(job.sequence)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn dead_letters(
        &self,
        destination: B256,
        after: &str,
    ) -> anyhow::Result<Vec<DeadLetter>> {
        sqlx::query("SELECT s.subscription,j.sequence,s.attempts,s.http_status,j.payload FROM delivery_subscriptions s
            JOIN delivery_jobs j ON j.subscription=s.subscription AND j.sequence=s.acknowledged+1
            WHERE s.destination=$1 AND s.dead AND s.subscription>$2 ORDER BY s.subscription LIMIT 100")
            .bind(destination.to_string()).bind(after).fetch_all(&self.pool).await?.into_iter().map(|r| Ok(DeadLetter {
                http_status:r.try_get("http_status")?, subscription:r.try_get("subscription")?, sequence:r.try_get("sequence")?, attempts:r.try_get("attempts")?,
                payload:r.try_get::<sqlx::types::Json<SinkBatch>,_>("payload")?.0
            })).collect()
    }

    async fn redrive(
        &self,
        destination: B256,
        subscription: &str,
        sequence: i64,
    ) -> anyhow::Result<bool> {
        Ok(sqlx::query("UPDATE delivery_subscriptions SET dead=FALSE, available_at=clock_timestamp(), attempts=0,
            lease=lease+1 WHERE destination=$1 AND subscription=$2 AND acknowledged+1=$3 AND dead")
            .bind(destination.to_string()).bind(subscription).bind(sequence).execute(&self.pool).await?.rows_affected()==1)
    }
}
