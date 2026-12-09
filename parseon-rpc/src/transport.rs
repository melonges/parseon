use std::sync::Arc;
use std::task::{Context, Poll};

use alloy::transports::http::Http;
use alloy::transports::http::reqwest::Client;
use alloy::transports::{TransportError, TransportFut};
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use parking_lot::RwLock;
use parseon_core::Url;
use tower::Service;

#[derive(Clone, Debug)]
pub(crate) struct RotatingHttp {
    inner: Arc<RwLock<Http<Client>>>,
}

impl RotatingHttp {
    pub(crate) fn new(client: Client, url: Url) -> Self {
        Self { inner: Arc::new(RwLock::new(Http::with_client(client, url))) }
    }

    pub(crate) fn guess_local(&self) -> bool {
        self.inner.read().guess_local()
    }

    pub(crate) fn set_url(&self, url: Url) {
        self.inner.write().set_url(url);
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
        self.inner.read().clone().call(request)
    }
}

#[cfg(test)]
mod tests {
    use super::{RotatingHttp, Url};
    use alloy::transports::http::reqwest::Client;

    #[test]
    fn set_url_rotates_the_shared_transport_for_every_clone() {
        let transport =
            RotatingHttp::new(Client::new(), Url::parse("http://localhost:8545").unwrap());
        let boxed_clone = transport.clone();

        transport.set_url(Url::parse("http://localhost:9545").unwrap());

        assert_eq!(boxed_clone.inner.read().url(), "http://localhost:9545/");
    }
}
