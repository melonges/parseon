use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::{self, Document, doc};
use mongodb::options::ReturnDocument;
use mongodb::{ClientSession, Database};

use parseon_core::B256;
use parseon_core::ports::sink::{
    DeadLetter, Delivery, DeliveryOutcome, Outbox, OutboxConfig, SinkBatch,
};

use crate::MongoStorage;

const SUBSCRIPTIONS: &str = "delivery_subscriptions";
const JOBS: &str = "delivery_jobs";

pub(super) async fn enqueue(
    db: &Database,
    session: &mut ClientSession,
    config: OutboxConfig,
    batch: &SinkBatch,
) -> anyhow::Result<()> {
    let destination = config.destination.to_string();
    let subscription = format!("{destination}-{}-{}", batch.chain_id, batch.monitor_id);
    let payload = serde_json::to_string(batch)?;
    let bytes = i64::try_from(payload.len())?;
    let row = db.collection::<Document>(SUBSCRIPTIONS).find_one_and_update(
        doc! { "_id": &subscription }, doc! {
            "$inc": { "published": 1_i64, "pending_bytes": bytes },
            "$setOnInsert": { "destination": destination, "acknowledged": 0_i64, "lease": 0_i64,
                "available_at": bson::DateTime::from_millis(0), "dead": false, "attempts": 0_i32 }
        }).upsert(true).return_document(ReturnDocument::After).session(&mut *session).await?
        .ok_or_else(|| anyhow::anyhow!("could not allocate webhook sequence"))?;
    anyhow::ensure!(
        row.get_i64("pending_bytes")? <= config.max_pending_bytes,
        parseon_core::ports::sink::RetentionExceeded {
            block_number: batch.block_number,
            monitor_id: parseon_core::MonitorId::new(batch.monitor_id)?
        }
    );
    let sequence = row.get_i64("published")?;
    db.collection::<Document>(JOBS).insert_one(doc! {
        "_id": { "subscription": subscription, "sequence": sequence }, "payload": payload, "bytes": bytes, "destination":config.destination.to_string(), "enqueued_at":bson::DateTime::now()
    }).session(session).await?;
    Ok(())
}

impl MongoStorage {
    async fn read_delivery(&self, row: &Document) -> anyhow::Result<Delivery> {
        let subscription = row.get_str("_id")?;
        let sequence = row.get_i64("acknowledged")? + 1;
        let job = self
            .database
            .collection::<Document>(JOBS)
            .find_one(doc! {
                "_id": { "subscription": subscription, "sequence": sequence }
            })
            .await?
            .ok_or_else(|| anyhow::anyhow!("outbox job is unavailable"))?;
        Ok(Delivery {
            subscription: subscription.to_owned(),
            sequence,
            attempts: row.get_i32("attempts")?,
            lease: row.get_i64("lease")?,
            payload: serde_json::from_str(job.get_str("payload")?)?,
        })
    }
}

#[async_trait]
impl Outbox for MongoStorage {
    async fn status(
        &self,
        destination: B256,
    ) -> anyhow::Result<parseon_core::ports::sink::OutboxStatus> {
        let destination = destination.to_string();
        let row = self.database.collection::<Document>(SUBSCRIPTIONS).aggregate([
            doc! {"$match": {"destination": &destination}},
            doc! {"$group":{"_id":null,"pending":{"$sum":{"$subtract":["$published","$acknowledged"]}},
                "bytes":{"$sum":"$pending_bytes"},"blocked":{"$sum":{"$cond":["$dead",1_i64,0_i64]}}}}
        ]).await?.try_next().await?;
        let Some(row) = row else {
            return Ok(parseon_core::ports::sink::OutboxStatus::default());
        };
        let oldest = self
            .database
            .collection::<Document>(JOBS)
            .find_one(doc! {"destination":destination})
            .sort(doc! {"enqueued_at":1})
            .projection(doc! {"enqueued_at":1})
            .await?;
        Ok(parseon_core::ports::sink::OutboxStatus {
            pending_deliveries: row.get_i64("pending")?,
            pending_bytes: row.get_i64("bytes")?,
            blocked_subscriptions: row.get_i64("blocked")?,
            oldest_enqueued_at: oldest.and_then(|j| {
                j.get_datetime("enqueued_at")
                    .ok()
                    .and_then(|d| chrono::DateTime::from_timestamp_millis(d.timestamp_millis()))
            }),
        })
    }

    async fn claim(&self, destination: B256) -> anyhow::Result<Option<Delivery>> {
        let row = self.database.collection::<Document>(SUBSCRIPTIONS).find_one_and_update(
            doc! { "destination": destination.to_string(), "dead":false,
                "$expr": { "$and": [ {"$lt":["$acknowledged","$published"]}, {"$lte":["$available_at","$$NOW"]} ] } },
            vec![doc! {"$set": { "lease": {"$add":["$lease",1_i64]}, "attempts": {"$add":["$attempts",1]},
                "available_at":{"$add":["$$NOW",45000]} } }]
        ).sort(doc! { "available_at":1, "_id":1 }).return_document(ReturnDocument::After).await?;
        match row {
            Some(row) => Ok(Some(self.read_delivery(&row).await?)),
            None => Ok(None),
        }
    }

    async fn finish(&self, job: &Delivery, outcome: DeliveryOutcome) -> anyhow::Result<()> {
        let db = self.database.clone();
        let subscription = job.subscription.clone();
        let sequence = job.sequence;
        let lease = job.lease;
        self.transaction(move |session| {
            let db = db.clone();
            let subscription = subscription.clone();
            Box::pin(async move {
                let jobs = db.collection::<Document>(JOBS);
                let mut fields = doc! { "lease":{"$add":["$lease",1_i64]}, "available_at":"$$NOW" };
                let job_key =
                    doc! { "_id": { "subscription": &subscription, "sequence": sequence } };
                match outcome {
                    DeliveryOutcome::Acknowledged => {
                        let Some(record) =
                            jobs.find_one(job_key.clone()).session(&mut *session).await?
                        else {
                            return Ok(());
                        };
                        fields.insert(
                            "pending_bytes",
                            doc! { "$subtract": ["$pending_bytes",record.get_i64("bytes")?] },
                        );
                        fields.insert("acknowledged", sequence);
                        fields.insert("attempts", 0);
                    }
                    DeliveryOutcome::Retry { delay_seconds } => {
                        fields.insert(
                            "available_at",
                            doc! { "$add": ["$$NOW",i64::from(delay_seconds)*1000] },
                        );
                    }
                    DeliveryOutcome::Dead { status } => {
                        fields.insert("http_status", i32::from(status));
                        fields.insert("dead", true);
                    }
                }
                let updated = db
                    .collection::<Document>(SUBSCRIPTIONS)
                    .update_one(
                        doc! {"_id": subscription, "lease":lease, "acknowledged":sequence-1},
                        vec![doc! {"$set":fields}],
                    )
                    .session(&mut *session)
                    .await?;
                if updated.matched_count == 1 && matches!(outcome, DeliveryOutcome::Acknowledged) {
                    jobs.delete_one(job_key).session(session).await?;
                }
                Ok(())
            })
        })
        .await
    }

    async fn dead_letters(
        &self,
        destination: B256,
        after: &str,
    ) -> anyhow::Result<Vec<DeadLetter>> {
        let mut rows = self
            .database
            .collection::<Document>(SUBSCRIPTIONS)
            .find(doc! { "destination":destination.to_string(), "dead":true, "_id":{"$gt":after} })
            .sort(doc! {"_id":1})
            .limit(100)
            .await?;
        let mut dead = Vec::new();
        while let Some(row) = rows.try_next().await? {
            let job = self.read_delivery(&row).await?;
            dead.push(DeadLetter {
                http_status: row.get_i32("http_status").ok(),
                subscription: job.subscription,
                sequence: job.sequence,
                attempts: job.attempts,
                payload: job.payload,
            });
        }
        Ok(dead)
    }

    async fn redrive(
        &self,
        destination: B256,
        subscription: &str,
        sequence: i64,
    ) -> anyhow::Result<bool> {
        if sequence < 1 {
            return Ok(false);
        }
        let result = self.database.collection::<Document>(SUBSCRIPTIONS).update_one(
            doc! {"_id":subscription, "destination":destination.to_string(), "dead":true, "acknowledged":sequence-1},
            doc! {"$set":{"dead":false,"attempts":0,"available_at":bson::DateTime::from_millis(0)}, "$inc":{"lease":1_i64}}
        ).await?;
        Ok(result.matched_count == 1)
    }
}
