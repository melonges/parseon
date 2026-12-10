use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use parseon_core::ports::Sink;
use parseon_core::ports::sink::{Delivery, DeliveryOutcome, Outbox};
use parseon_core::{B256, Url};
use sha2::Sha256;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub struct WebhookSink {
    wake: Arc<Notify>,
}

impl Sink for WebhookSink {
    fn notify(&self) {
        self.wake.notify_one();
    }
}

struct Dispatcher {
    client: reqwest::Client,
    url: Url,
    secret: String,
    outbox: Arc<dyn Outbox>,
    destination: B256,
}

impl WebhookSink {
    pub fn start(
        url: Url,
        secret: String,
        destination: B256,
        concurrency: NonZeroUsize,
        outbox: Arc<dyn Outbox>,
        cancel: CancellationToken,
    ) -> anyhow::Result<(Self, JoinHandle<()>)> {
        anyhow::ensure!(!secret.is_empty(), "webhook signing secret is empty");
        let dispatcher = Arc::new(Dispatcher {
            url,
            secret,
            destination,
            outbox,
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()?,
        });
        let sink = Self::default();
        let wake = sink.wake.clone();
        let handle = tokio::spawn(async move {
            let mut active = JoinSet::new();
            while !cancel.is_cancelled() {
                if active.len() < concurrency.get() {
                    let claim = tokio::select! {
                        () = cancel.cancelled() => break,
                        result = dispatcher.outbox.claim(dispatcher.destination) => result
                    };
                    match claim {
                        Ok(Some(job)) => {
                            let dispatcher = dispatcher.clone();
                            active.spawn(async move { dispatcher.deliver(job).await });
                            continue;
                        }
                        Ok(None) => {}
                        Err(_) => tracing::warn!("webhook outbox claim failed"),
                    }
                }
                tokio::select! {
                    () = cancel.cancelled() => break,
                    result = active.join_next(), if !active.is_empty() => {
                        if result.is_some_and(|result| result.is_err()) {
                            tracing::error!("webhook delivery task exited unexpectedly");
                        }
                    }
                    () = wake.notified() => {}
                    () = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            }
            if tokio::time::timeout(Duration::from_secs(12), async {
                while active.join_next().await.is_some() {}
            })
            .await
            .is_err()
            {
                active.shutdown().await;
            }
        });
        Ok((sink, handle))
    }
}

impl Dispatcher {
    async fn deliver(&self, job: Delivery) {
        let outcome = match self.post(&job).await {
            Ok(status) if status.is_success() => DeliveryOutcome::Acknowledged,
            Ok(status)
                if status.is_redirection()
                    || (status.is_client_error()
                        && !matches!(status.as_u16(), 408 | 425 | 429)) =>
            {
                DeliveryOutcome::Dead { status: status.as_u16() }
            }
            _ => DeliveryOutcome::Retry { delay_seconds: 1 << (job.attempts - 1).clamp(0, 5) },
        };
        if let Err(error) = self.outbox.finish(&job, outcome).await {
            tracing::warn!(%error, "could not record webhook delivery outcome");
        }
    }

    async fn post(&self, job: &Delivery) -> anyhow::Result<reqwest::StatusCode> {
        let body = serde_json::to_vec(&job.envelope())?;
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs().to_string();
        let signature = signature(self.secret.as_bytes(), &timestamp, &body)?;
        let response = self
            .client
            .post(self.url.clone())
            .header("content-type", "application/json")
            .header("x-parseon-timestamp", timestamp)
            .header("x-parseon-signature", signature)
            .body(body)
            .send()
            .await?;
        Ok(response.status())
    }
}

fn signature(secret: &[u8], timestamp: &str, body: &[u8]) -> anyhow::Result<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret)?;
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    Ok(hex::encode(mac.finalize().into_bytes()))
}
