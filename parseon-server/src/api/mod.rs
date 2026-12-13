pub(crate) mod access;
#[cfg(feature = "webhook-sink")]
mod deliveries;
pub(crate) mod dto;
pub(crate) mod handlers;
pub(crate) mod openapi;
pub(crate) mod routes;

use access::Access;
use std::sync::Arc;
use utoipa::OpenApi;
use utoipa_axum::router::OpenApiRouter;
use utoipa_swagger_ui::SwaggerUi;

use crate::api::openapi::ApiDoc;
use parseon_core::ports::Telemetry;
use parseon_core::services::{ChainService, MonitorService};
use parseon_core::status::RuntimeStatus;

#[derive(Clone)]
pub(crate) struct AppState {
    #[cfg(feature = "webhook-sink")]
    deliveries: Option<deliveries::Deliveries>,
    pub chains: ChainService,
    pub monitors: MonitorService,
    pub runtime_status: RuntimeStatus,
    pub telemetry: std::sync::Arc<dyn Telemetry>,
}

impl AppState {
    #[cfg(feature = "webhook-sink")]
    pub(crate) fn with_deliveries(
        mut self,
        outbox: Arc<dyn parseon_core::ports::sink::Outbox>,
        destination: parseon_core::B256,
    ) -> Self {
        self.deliveries = Some(deliveries::Deliveries { outbox, destination });
        self
    }

    pub(crate) fn new(
        chains: ChainService,
        monitors: MonitorService,
        runtime_status: RuntimeStatus,
        telemetry: std::sync::Arc<dyn Telemetry>,
    ) -> Self {
        Self {
            chains,
            monitors,
            runtime_status,
            telemetry,
            #[cfg(feature = "webhook-sink")]
            deliveries: None,
        }
    }
}

pub(crate) fn router(state: AppState, access: Arc<Access>) -> axum::Router {
    let router = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .merge(routes::health_routes())
        .merge(routes::chain_routes())
        .merge(routes::monitor_routes())
        .merge(routes::filter_routes());
    #[cfg(feature = "webhook-sink")]
    let router = router
        .routes(utoipa_axum::routes!(deliveries::status))
        .routes(utoipa_axum::routes!(deliveries::list))
        .routes(utoipa_axum::routes!(deliveries::redrive));
    let (router, mut openapi) = router.split_for_parts();

    if access.authenticated() {
        openapi::require_bearer(&mut openapi);
    }
    let cors = access.cors();
    router
        .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", openapi))
        .layer(axum::middleware::from_fn_with_state(access, access::authorize))
        .layer(cors)
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode, header};
    use serde_json::Value;
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt;

    use super::{AppState, router};
    use parseon_core::ports::NoopSink;
    use parseon_core::services::{ChainService, MonitorService};
    use parseon_core::status::{ChainStatus, RuntimeStatus};
    use parseon_core::supervisor::{Supervisor, SupervisorConfig, SupervisorDependencies};
    use parseon_rpc::JsonRpcBlockSourceFactory;

    fn test_router() -> axum::Router {
        test_router_with_access(&crate::config::ManagementConfig::default())
    }

    fn test_router_with_access(config: &crate::config::ManagementConfig) -> axum::Router {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres:postgres@localhost/parseon")
            .expect("test database URL should be valid");
        let statuses = RuntimeStatus::default();
        let running = ChainStatus::starting(42, None);
        running.record_success(20_000_000);
        statuses.replace(running);
        statuses.replace(ChainStatus::disabled(8453));
        let storage = Arc::new(parseon_postgres::PostgresStorage::new(pool));
        let sources = Arc::new(JsonRpcBlockSourceFactory::default());
        let telemetry = Arc::new(crate::metrics::Metrics::default());
        let supervisor = Supervisor::new(
            SupervisorConfig {
                max_commit_rows: NonZeroUsize::new(1000).unwrap(),
                prepared_bytes: NonZeroUsize::new(64 << 20).unwrap(),
                batch_size: NonZeroU64::new(10).expect("non-zero"),
                poll_interval: Duration::from_secs(1),
                block_concurrency: NonZeroUsize::new(2).expect("non-zero"),
                storage_write_concurrency: NonZeroUsize::new(2).expect("non-zero"),
            },
            Vec::new(),
            SupervisorDependencies {
                storage: storage.clone(),
                sink: Arc::new(NoopSink),
                source_factory: sources.clone(),
                cache_factory: Arc::new(parseon_memory_cache::MemoryBlockCacheFactory::new(0, 0)),
                statuses: statuses.clone(),
                telemetry: telemetry.clone(),
            },
        );
        router(
            AppState::new(
                ChainService::new(storage.clone(), sources.clone(), supervisor.handle()),
                MonitorService::new(storage, sources),
                statuses,
                telemetry,
            ),
            Arc::new(super::Access::new(config, "127.0.0.1:8080".parse().unwrap()).unwrap()),
        )
    }

    #[tokio::test]
    async fn serves_complete_openapi_document() {
        let response = test_router()
            .oneshot(Request::builder().uri("/api-docs/openapi.json").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::CONTENT_TYPE).unwrap(), "application/json");

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let document: Value = serde_json::from_slice(&body).unwrap();
        let paths = document["paths"].as_object().unwrap();

        let expected_operations = [
            ("/healthz", "get", &["200"][..]),
            ("/readyz", "get", &["200", "503"][..]),
            ("/status", "get", &["200"][..]),
            ("/chains/{chain_id}/health", "get", &["200", "404"][..]),
            ("/chains/{chain_id}/deletion-impact", "get", &["200", "404"][..]),
            ("/monitors/{id}/deletion-impact", "get", &["200", "404"][..]),
            (
                "/monitors/{id}/revisions/{revision}/results",
                "get",
                &["200", "400", "404", "409"][..],
            ),
            ("/metrics", "get", &["200", "500"][..]),
            ("/chains", "get", &["200", "500"][..]),
            ("/chains", "post", &["200", "400", "500"][..]),
            ("/chains/{chain_id}", "get", &["200", "500"][..]),
            ("/chains/{chain_id}", "patch", &["200", "400", "500"][..]),
            ("/chains/{chain_id}", "delete", &["204", "500"][..]),
            ("/monitors", "get", &["200", "500"][..]),
            ("/monitors", "post", &["200", "400", "500"][..]),
            ("/filters/preview", "post", &["200", "400", "500"][..]),
            ("/monitors/{id}", "get", &["200", "500"][..]),
            ("/monitors/{id}", "patch", &["200", "400", "500"][..]),
            ("/monitors/{id}", "delete", &["204", "500"][..]),
            ("/monitors/{id}/results", "get", &["200", "400", "500"][..]),
        ];

        for (path, method, expected_statuses) in expected_operations {
            let responses = paths[path][method]["responses"].as_object().unwrap();
            for status in expected_statuses {
                assert!(
                    responses.contains_key(*status),
                    "missing {status} response for {method} {path}"
                );
            }
        }

        let schemas = document["components"]["schemas"].as_object().unwrap();
        for schema in [
            "AbiParamSchema",
            "MonitorResults",
            "ChainRow",
            "ChainStatusRow",
            "CreateChain",
            "CreateMonitor",
            "ErrorResponse",
            "FilterPreviewRequest",
            "FilterPreviewResponse",
            "FilterSampleInput",
            "Health",
            "MonitorResult",
            "MonitorRow",
            "ResultWatermark",
            "Status",
            "UpdateMonitor",
            "UpdateChain",
        ] {
            assert!(schemas.contains_key(schema), "missing schema {schema}");
        }
        let abi_param_properties = schemas["AbiParamSchema"]["properties"].as_object().unwrap();
        assert_eq!(abi_param_properties.len(), 3);
        assert!(abi_param_properties.contains_key("name"));
        assert!(abi_param_properties.contains_key("sol_type"));
        assert!(abi_param_properties.contains_key("indexed"));
        assert!(!schemas.contains_key("SqlKind"));
        assert!(schemas["ChainRow"]["properties"].get("rpc_url").is_none());
        assert_eq!(schemas["CreateChain"]["properties"]["rpc_url"]["writeOnly"], true);
        assert_eq!(schemas["CreateChain"]["properties"]["rpc_url"]["format"], "uri");
        assert!(schemas["MonitorRow"]["properties"].get("chain_id").is_some());
        assert_eq!(schemas["CreateMonitor"]["oneOf"].as_array().unwrap().len(), 2);
        for name in ["AddressMonitor", "AbiMonitor"] {
            assert!(schemas[name]["properties"].get("chain_id").is_some());
        }

        let monitor_parameters = paths["/monitors"]["get"]["parameters"].as_array().unwrap();
        assert_eq!(monitor_parameters[0]["name"], "chain_id");

        assert_result_query_parameters(paths);
    }

    fn assert_result_query_parameters(paths: &serde_json::Map<String, Value>) {
        let result_parameters =
            paths["/monitors/{id}/results"]["get"]["parameters"].as_array().unwrap();
        let parameter_names = result_parameters
            .iter()
            .map(|parameter| parameter["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            parameter_names,
            [
                "id",
                "limit",
                "cursor",
                "from_block",
                "to_block",
                "field",
                "op",
                "value",
                "tx_hash",
                "activity_filter"
            ]
        );
        let revision_parameters =
            paths["/monitors/{id}/revisions/{revision}/results"]["get"]["parameters"]
                .as_array()
                .unwrap();
        assert!(revision_parameters.iter().any(|parameter| parameter["name"] == "publication"));
    }

    #[tokio::test]
    async fn scopes_protect_management_operations_and_leave_probes_public() {
        let config = crate::config::ManagementConfig {
            admin_token: Some("a".repeat(32)),
            operator_token: Some("o".repeat(32)),
            reader_token: Some("r".repeat(32)),
            ..Default::default()
        };
        let app = test_router_with_access(&config);
        for (method, path, token, status) in [
            ("GET", "/healthz", None, StatusCode::OK),
            ("GET", "/status", None, StatusCode::UNAUTHORIZED),
            ("GET", "/status", Some('x'), StatusCode::UNAUTHORIZED),
            ("GET", "/status", Some('r'), StatusCode::OK),
            ("POST", "/monitors", Some('r'), StatusCode::FORBIDDEN),
            ("POST", "/monitors", Some('o'), StatusCode::BAD_REQUEST),
            ("PATCH", "/monitors/1", Some('o'), StatusCode::BAD_REQUEST),
            ("POST", "/chains", Some('o'), StatusCode::FORBIDDEN),
            ("DELETE", "/monitors/0", Some('o'), StatusCode::FORBIDDEN),
            ("DELETE", "/monitors/0", Some('a'), StatusCode::BAD_REQUEST),
            ("POST", "/filters/preview", Some('r'), StatusCode::BAD_REQUEST),
        ] {
            let mut request = Request::builder().method(method).uri(path);
            if let Some(token) = token {
                request = request.header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", token.to_string().repeat(32)),
                );
            }
            let response = app.clone().oneshot(request.body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), status, "{method} {path}");
        }
    }

    #[tokio::test]
    async fn unauthenticated_local_requests_require_local_authority() {
        let app = test_router();
        let request = Request::builder()
            .uri("/status")
            .header(header::HOST, "console.example:8080")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(request).await.unwrap().status(), StatusCode::FORBIDDEN);
        let request = Request::builder()
            .uri("/status")
            .header(header::HOST, "localhost:8080")
            .header(header::ORIGIN, "https://other.example")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.oneshot(request).await.unwrap().status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn cors_grants_only_configured_origins() {
        let app = test_router_with_access(&crate::config::ManagementConfig {
            cors_origins: vec!["https://console.example".into()],
            ..Default::default()
        });
        for (origin, granted) in
            [("https://console.example", true), ("https://other.example", false)]
        {
            let request = Request::builder()
                .method("OPTIONS")
                .uri("/monitors")
                .header(header::ORIGIN, origin)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(
                response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_some(),
                granted
            );
        }
    }

    #[tokio::test]
    async fn reports_finalized_runtime_status() {
        let response = test_router()
            .oneshot(Request::builder().uri("/status").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["mode"], "finalized");
        assert_eq!(status["chains"].as_array().unwrap().len(), 2);
        assert_eq!(status["chains"][0]["chain_id"], 42);
        assert_eq!(status["chains"][0]["enabled"], true);
        assert_eq!(status["chains"][0]["finalized_head"], 20_000_000);
        assert_eq!(status["chains"][0]["worker_state"], "running");
        assert!(status["chains"][0]["last_successful_poll_at"].is_string());
        assert!(status["chains"][0]["last_error"].is_null());
        assert_eq!(status["chains"][1]["chain_id"], 8453);
        assert_eq!(status["chains"][1]["worker_state"], "disabled");
        assert!(status["chains"][1].get("finalized_head").is_none());
    }

    #[tokio::test]
    async fn serves_embedded_swagger_ui() {
        let app = test_router();
        let redirect = app
            .clone()
            .oneshot(Request::builder().uri("/swagger-ui").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(redirect.status(), StatusCode::SEE_OTHER);
        assert_eq!(redirect.headers().get(header::LOCATION).unwrap(), "/swagger-ui/");

        let response = app
            .oneshot(Request::builder().uri("/swagger-ui/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
    }

    #[tokio::test]
    async fn serves_prometheus_metrics() {
        let response = test_router()
            .oneshot(Request::builder().uri("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/plain; version=0.0.4; charset=utf-8"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("parseon_rpc_operations"));
        assert!(!body.contains("rpc_url"));
    }
}
