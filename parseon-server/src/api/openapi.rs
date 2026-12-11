use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Parseon API",
        description = "HTTP API for managing Parseon EVM chains, monitors, and decoded results"
    ),
    tags(
        (name = "health", description = "Service health, finalized indexing status, and metrics"),
        (name = "chains", description = "EVM chain registry management"),
        (name = "monitors", description = "EVM call, event, and address activity monitor management"),
        (name = "filters", description = "Stateless monitor filter validation and preview"),
        (name = "results", description = "Search decoded monitor results")
    )
)]
pub(crate) struct ApiDoc;

pub(crate) fn require_bearer(doc: &mut utoipa::openapi::OpenApi) {
    use utoipa::openapi::security::{Http, HttpAuthScheme, SecurityRequirement, SecurityScheme};

    doc.components
        .get_or_insert_with(Default::default)
        .add_security_scheme("bearer", SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)));
    doc.security = Some(vec![SecurityRequirement::new("bearer", Vec::<String>::new())]);
    for path in ["/healthz", "/readyz"] {
        if let Some(operation) = doc.paths.paths.get_mut(path).and_then(|path| path.get.as_mut()) {
            operation.security = Some(Vec::new());
        }
    }
}
