use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

use alloy::transports::http::Http;
use alloy::transports::http::reqwest::Client;
use alloy::transports::http::reqwest::header::{HeaderMap, HeaderName};
use alloy::transports::{TransportError, TransportErrorKind, TransportFut};
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use parking_lot::RwLock;
use parseon_core::Url;
use tower::Service;

#[derive(Clone)]
pub(crate) struct RotatingHttp {
    inner: Arc<RwLock<Http<Client>>>,
    backoff: Arc<RwLock<Backoff>>,
    credits: Option<Arc<ReportedCredits>>,
    chain_id: Arc<OnceLock<u64>>,
    telemetry: Arc<dyn parseon_core::ports::Telemetry>,
}

impl RotatingHttp {
    pub(crate) fn new(
        client: Client,
        url: Url,
        credit_count_header: Option<HeaderName>,
        telemetry: Arc<dyn parseon_core::ports::Telemetry>,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(Http::with_client(client, url))),
            backoff: Arc::default(),
            credits: credit_count_header.map(|header| {
                Arc::new(ReportedCredits { header, pending: parking_lot::Mutex::default() })
            }),
            chain_id: Arc::default(),
            telemetry,
        }
    }

    pub(crate) fn set_chain_id(&self, chain_id: u64) {
        self.chain_id.get_or_init(|| chain_id);
        if let Some(credits) = &self.credits {
            credits.flush(self.chain_id.get().copied(), self.telemetry.as_ref());
        }
    }

    pub(crate) fn guess_local(&self) -> bool {
        self.inner.read().guess_local()
    }

    pub(crate) fn url(&self) -> Url {
        Url::parse(self.inner.read().url()).expect("transport owns a parsed URL")
    }

    pub(crate) fn set_url(&self, url: Url) {
        self.inner.write().set_url(url);
        *self.backoff.write() = Backoff::default();
    }
}

struct ReportedCredits {
    header: HeaderName,
    pending: parking_lot::Mutex<(u64, u64)>,
}

impl ReportedCredits {
    fn record(&self, headers: &HeaderMap) {
        let mut values = headers.get_all(&self.header).iter();
        let Some(value) = values.next().and_then(|value| value.to_str().ok()) else { return };
        if values.next().is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
            return;
        }
        if let Ok(units) = value.parse::<u64>() {
            let mut pending = self.pending.lock();
            pending.0 = pending.0.saturating_add(units);
            pending.1 = pending.1.saturating_add(1);
        }
    }

    fn flush(&self, chain: Option<u64>, telemetry: &dyn parseon_core::ports::Telemetry) {
        if let Some(chain) = chain {
            let (units, reports) = std::mem::take(&mut *self.pending.lock());
            if reports > 0 {
                telemetry.rpc_credits(chain, units, reports);
            }
        }
    }
}

#[derive(Default)]
struct Backoff {
    until: Option<Instant>,
    failures: u32,
}

pub(crate) fn retry_after(value: &str) -> Option<Duration> {
    value.parse().map(Duration::from_secs).ok().or_else(|| {
        httpdate::parse_http_date(value)
            .ok()
            .map(|date| date.duration_since(SystemTime::now()).unwrap_or_default())
    })
}

impl RotatingHttp {
    async fn send(&self, request: RequestPacket) -> Result<ResponsePacket, TransportError> {
        let chain = self.chain_id.get().copied();
        let started = Instant::now();
        let mut waited = false;
        loop {
            let deadline = self.backoff.read().until.filter(|time| *time > Instant::now());
            let Some(deadline) = deadline else { break };
            waited = true;
            tokio::time::sleep_until(deadline).await;
        }
        if waited && let Some(chain) = chain {
            self.telemetry.rpc_wait(chain, "backoff", started.elapsed());
        }

        let http = self.inner.read().clone();
        let elements = request.len();
        let is_batch = matches!(request, RequestPacket::Batch(_));
        let headers = request.headers();
        let body = request.serialize().map_err(TransportError::ser_err)?;
        if let Some(chain) = chain {
            self.telemetry.rpc_sent(chain, elements, body.get().len());
        }
        let response = http
            .client()
            .post(http.url())
            .headers(headers)
            .header("content-type", "application/json")
            .body(Box::<str>::from(body).into_string())
            .send()
            .await
            .map_err(TransportErrorKind::custom)?;
        let status = response.status();
        if let Some(credits) = &self.credits {
            credits.record(response.headers());
            credits.flush(self.chain_id.get().copied(), self.telemetry.as_ref());
        }
        let server_wait = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(retry_after);
        let bytes = response.bytes().await.map_err(TransportErrorKind::custom)?;
        if let Some(chain) = chain {
            self.telemetry.rpc_received(chain, bytes.len());
        }
        let packet = serde_json::from_slice::<ResponsePacket>(&bytes);
        let throttled = status.as_u16() == 429
            || (status.as_u16() == 503 && server_wait.is_some())
            || packet.as_ref().is_ok_and(|packet| {
                packet.iter_errors().any(|error| {
                    let message = error.message.to_ascii_lowercase();
                    error.is_retry_err()
                        && ["rate limit", "too many requests", "rate exceeded", "credits"]
                            .iter()
                            .any(|part| message.contains(part))
                })
            });
        if throttled {
            let mut gate = self.backoff.write();
            gate.failures = gate.failures.saturating_add(1);
            let delay = Duration::from_millis(250 << gate.failures.min(7));
            let jitter = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .subsec_nanos()
                % 250;
            let wait = server_wait
                .unwrap_or_default()
                .max(delay)
                .saturating_add(Duration::from_millis(u64::from(jitter)));
            let deadline = Instant::now()
                .checked_add(wait)
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(u64::from(u32::MAX)));
            gate.until = Some(gate.until.unwrap_or(deadline).max(deadline));
        } else if status.is_success() {
            let mut gate = self.backoff.write();
            if gate.until.is_none_or(|deadline| deadline <= Instant::now()) {
                *gate = Backoff::default();
            }
        }
        if !status.is_success()
            && (throttled
                || matches!(status.as_u16(), 401 | 403)
                || !packet.as_ref().is_ok_and(ResponsePacket::is_error))
        {
            return Err(TransportErrorKind::http_error(
                status.as_u16(),
                "RPC HTTP request failed".into(),
            ));
        }
        let packet =
            packet.map_err(|error| TransportError::deser_err(error, "invalid RPC response"))?;
        if is_batch
            && let ResponsePacket::Single(response) = &packet
            && response.id.is_none()
            && let Some(error) = response.payload.as_error()
        {
            return Err(TransportError::ErrorResp(error.clone()));
        }
        Ok(packet)
    }
}

impl Service<RequestPacket> for RotatingHttp {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), TransportError>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let transport = self.clone();
        Box::pin(async move { transport.send(request).await })
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;

    use super::{RotatingHttp, Url};
    use alloy::transports::http::reqwest::Client;

    fn read_request(socket: &TcpStream) -> serde_json::Value {
        let mut reader = BufReader::new(socket);
        let mut size = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" {
                break;
            }
            assert!(!line.is_empty(), "unexpected end of request headers");
            if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                size = value.trim().parse().unwrap();
            }
        }
        let mut request = vec![0; size];
        reader.read_exact(&mut request).unwrap();
        serde_json::from_slice(&request).unwrap()
    }

    #[tokio::test]
    async fn surfaces_an_unmatched_batch_rejection_as_an_rpc_error() {
        use alloy::providers::Provider;
        use alloy::rpc::client::BatchRequest;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap()).parse().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_request(&socket);
            assert_eq!(request.as_array().unwrap().len(), 2);
            let body = r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}"#;
            write!(socket, "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });
        let (source, _) = crate::provider::build(
            &endpoint,
            None,
            std::sync::Arc::new(parseon_core::ports::NoopTelemetry),
        )
        .unwrap();
        let mut batch = BatchRequest::new(source.client());
        let _first = batch.add_call::<_, String>("eth_chainId", &()).unwrap();
        let _second = batch.add_call::<_, String>("eth_chainId", &()).unwrap();
        let error = batch.send().await.unwrap_err();

        assert_eq!(error.as_error_resp().unwrap().code, -32600);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn honors_http_retry_after_across_requests() {
        use alloy::providers::Provider;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap()).parse().unwrap();
        let server = std::thread::spawn(move || {
            for attempt in 0..2 {
                let (mut socket, _) = listener.accept().unwrap();
                let request = read_request(&socket);
                let (status, body) = if attempt == 0 {
                    ("429 Too Many Requests\r\nRetry-After: 1", "throttled".into())
                } else {
                    (
                        "200 OK",
                        serde_json::json!({"jsonrpc":"2.0","id":request["id"],"result":"0x1"})
                            .to_string(),
                    )
                };
                write!(socket, "HTTP/1.1 {status}\r\nFixture-Charge: 7\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let (source, transport) = crate::provider::build(
            &endpoint,
            Some("fixture-charge".parse().unwrap()),
            std::sync::Arc::new(parseon_core::ports::NoopTelemetry),
        )
        .unwrap();
        assert!(source.get_chain_id().await.is_err());
        let start = std::time::Instant::now();
        assert_eq!(source.get_chain_id().await.unwrap(), 1);
        assert!(start.elapsed() >= std::time::Duration::from_millis(950));
        assert_eq!(*transport.credits.as_ref().unwrap().pending.lock(), (14, 2));
        transport.set_chain_id(1);
        assert_eq!(*transport.credits.as_ref().unwrap().pending.lock(), (0, 0));
        server.join().unwrap();
    }

    #[test]
    fn only_counts_unambiguous_provider_charge_headers() {
        use super::{HeaderMap, ReportedCredits};
        let credits = ReportedCredits {
            header: "fixture-charge".parse().unwrap(),
            pending: parking_lot::Mutex::default(),
        };
        for values in
            [vec![], vec!["-2"], vec!["1.5"], vec!["2", "3"], vec!["none"], vec!["0"], vec!["15"]]
        {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append("fixture-charge", value.parse().unwrap());
            }
            credits.record(&headers);
        }
        assert_eq!(*credits.pending.lock(), (15, 2));
    }

    #[test]
    fn set_url_rotates_the_shared_transport_for_every_clone() {
        let transport = RotatingHttp::new(
            Client::new(),
            Url::parse("http://localhost:8545").unwrap(),
            None,
            std::sync::Arc::new(parseon_core::ports::NoopTelemetry),
        );
        let boxed_clone = transport.clone();

        transport.set_url(Url::parse("http://localhost:9545").unwrap());

        assert_eq!(boxed_clone.inner.read().url(), "http://localhost:9545/");
    }
}
