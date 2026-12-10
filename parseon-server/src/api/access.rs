use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::ensure;
use axum::Json;
use axum::extract::{MatchedPath, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use parseon_core::Url;
use parseon_core::ports::{BlockSource, BlockSourceFactory};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tower_http::cors::CorsLayer;

use super::dto::ErrorResponse;
use crate::config::ManagementConfig;

#[derive(Clone, Copy, PartialOrd, Ord, PartialEq, Eq, Debug)]
pub(crate) enum Role {
    Reader,
    Operator,
    Admin,
}

#[derive(Clone, Copy)]
pub(crate) struct ScanLimit(pub(crate) Option<u64>);

pub(crate) struct Access {
    credentials: Vec<([u8; 32], Role)>,
    pub(crate) max_operator_backfill: u64,
    origins: Vec<HeaderValue>,
}

impl Access {
    pub(crate) fn new(config: &ManagementConfig, listen: SocketAddr) -> anyhow::Result<Self> {
        ensure!(
            config.admin_token.is_some()
                || (listen.ip().is_loopback()
                    && config.operator_token.is_none()
                    && config.reader_token.is_none()),
            "ADMIN_TOKEN is required for a network listener or scoped credentials"
        );
        ensure!(
            listen.ip().is_loopback() || !config.rpc_allowed_origins.is_empty(),
            "RPC_ALLOWED_ORIGINS is required for a network listener"
        );
        let mut credentials = Vec::new();
        for (role, token) in [
            (Role::Admin, &config.admin_token),
            (Role::Operator, &config.operator_token),
            (Role::Reader, &config.reader_token),
        ] {
            if let Some(token) = token {
                ensure!(
                    token.len() >= 32 && token.bytes().all(|byte| byte.is_ascii_graphic()),
                    "management credentials require at least 32 visible ASCII characters"
                );
                let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
                ensure!(
                    !credentials.iter().any(|(other, _)| hash == *other),
                    "management credentials must differ by scope"
                );
                credentials.push((hash, role));
            }
        }
        let origins = config
            .cors_origins
            .iter()
            .map(|value| HeaderValue::from_str(value))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { credentials, max_operator_backfill: config.max_operator_backfill, origins })
    }

    pub(crate) fn authenticated(&self) -> bool {
        !self.credentials.is_empty()
    }

    pub(crate) fn cors(&self) -> CorsLayer {
        CorsLayer::new()
            .allow_origin(self.origins.clone())
            .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::PATCH, Method::DELETE])
            .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
    }

    fn local_authority_allowed(&self, req: &Request) -> bool {
        let host = req
            .uri()
            .authority()
            .map(axum::http::uri::Authority::as_str)
            .or_else(|| req.headers().get(header::HOST).and_then(|value| value.to_str().ok()));
        let local = |authority: &str| {
            let Ok(authority) = authority.parse::<axum::http::uri::Authority>() else {
                return false;
            };
            let name = authority.host().trim_matches(['[', ']']);
            name.eq_ignore_ascii_case("localhost")
                || name.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
        };
        if host.is_some_and(|value| !local(value)) {
            return false;
        }
        req.headers().get(header::ORIGIN).is_none_or(|origin| {
            self.origins.contains(origin)
                || origin
                    .to_str()
                    .ok()
                    .and_then(|text| text.parse::<axum::http::Uri>().ok())
                    .is_some_and(|uri| {
                        uri.authority().is_some_and(|value| Some(value.as_str()) == host)
                    })
        })
    }

    fn authenticate(&self, req: &Request) -> Option<Role> {
        if !self.authenticated() {
            return Some(Role::Admin);
        }
        let (scheme, token) =
            req.headers().get(header::AUTHORIZATION)?.to_str().ok()?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.credentials
            .iter()
            .find_map(|(key, role)| bool::from(key.ct_eq(&hash)).then_some(*role))
    }
}

pub(crate) struct AllowedRpcSources {
    pub(crate) factory: Arc<dyn BlockSourceFactory>,
    pub(crate) origins: Vec<String>,
}

impl BlockSourceFactory for AllowedRpcSources {
    fn historical_source(
        &self,
        chain: parseon_core::Chain,
        target: &parseon_core::Target,
        start: u64,
        head: u64,
    ) -> &'static str {
        self.factory.historical_source(chain, target, start, head)
    }

    fn connect(&self, rpc_url: &Url) -> anyhow::Result<Arc<dyn BlockSource>> {
        ensure!(
            matches!(rpc_url.scheme(), "http" | "https")
                && (self.origins.is_empty()
                    || self.origins.contains(&rpc_url.origin().ascii_serialization())),
            "RPC origin is unavailable under the configured policy"
        );
        self.factory.connect(rpc_url)
    }
}

pub(crate) async fn authorize(
    State(access): State<Arc<Access>>,
    mut req: Request,
    next: Next,
) -> Response {
    if !access.authenticated() && !access.local_authority_allowed(&req) {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                code: "forbidden",
                error: "local management origin required".into(),
            }),
        )
            .into_response();
    }
    let path = req.uri().path();
    let method = req.method().clone();
    let reading = method == Method::GET || method == Method::HEAD;
    if reading
        && (matches!(path, "/healthz" | "/readyz" | "/api-docs/openapi.json" | "/swagger-ui")
            || path.starts_with("/swagger-ui/"))
    {
        return next.run(req).await;
    }
    let route =
        req.extensions().get::<MatchedPath>().map_or("unmatched", MatchedPath::as_str).to_owned();
    let id = path.split('/').nth(2).and_then(|part| part.parse::<u64>().ok());
    let required = if route.ends_with("/deletion-impact") {
        Role::Admin
    } else if reading
        || (method == Method::POST && matches!(path, "/filters/preview" | "/manifests/plan"))
    {
        Role::Reader
    } else if (method == Method::POST && matches!(route.as_str(), "/monitors" | "/manifests/apply"))
        || (method == Method::PATCH && route == "/monitors/{id}")
    {
        Role::Operator
    } else {
        Role::Admin
    };
    let role = access.authenticate(&req);
    let response = match role {
        Some(role) if role >= required => {
            req.extensions_mut().insert(ScanLimit(
                (role == Role::Operator).then_some(access.max_operator_backfill),
            ));
            next.run(req).await
        }
        Some(_) => (
            StatusCode::FORBIDDEN,
            Json(ErrorResponse { code: "forbidden", error: "insufficient scope".into() }),
        )
            .into_response(),
        None => (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(ErrorResponse {
                code: "unauthorized",
                error: "bearer credential required".into(),
            }),
        )
            .into_response(),
    };
    if required > Role::Reader {
        tracing::info!(%method, %route, ?id, ?role, status = response.status().as_u16(), "management request");
    }
    response
}
