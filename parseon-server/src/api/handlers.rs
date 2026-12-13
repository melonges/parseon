use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;

use crate::api::AppState;
use crate::api::dto::{
    ChainRow, ChainStatusRow, CoverageRow, CreateChain, CreateMonitor, DeletionImpact,
    ErrorResponse, FilterPreviewRequest, FilterPreviewResponse, Health, Manifest, ManifestPlan,
    MonitorResults, MonitorRow, ResultsQuery, Status, UpdateChain, UpdateMonitor,
};
use crate::error::{AppError, AppResult};
use parseon_core::MonitorId;
use parseon_core::commands::{
    CreateChain as CreateChainCommand, PageLimit, PreviewFilter as PreviewFilterCommand,
    UpdateChain as UpdateChainCommand,
};

#[utoipa::path(get, path="/chains/{chain_id}/health", tag="health",
    params(("chain_id"=u64,Path)), responses((status=200,description="Worker state, indexing lag, publication age and blocked intervals",body=ChainStatusRow),(status=404,description="Missing chain",body=ErrorResponse)))]
pub(crate) async fn chain_health(
    State(state): State<AppState>,
    Path(chain_id): Path<u64>,
) -> AppResult<Json<ChainStatusRow>> {
    let snapshot = state
        .runtime_status
        .get(chain_id)
        .ok_or_else(|| AppError::NotFound("chain not found".into()))?;
    Ok(Json(snapshot.into()))
}

#[utoipa::path(get, path="/chains/{chain_id}/deletion-impact", tag="chains",
    params(("chain_id"=u64,Path)), responses((status=200,description="Affected physical monitors and decoded results",body=DeletionImpact),(status=404,description="Missing chain",body=ErrorResponse)))]
pub(crate) async fn chain_deletion_impact(
    State(state): State<AppState>,
    Path(chain_id): Path<u64>,
) -> AppResult<Json<DeletionImpact>> {
    let target = parseon_core::ports::DeletionTarget::Chain(parseon_core::Chain::new(chain_id));
    Ok(Json(state.monitors.deletion_impact(target).await?.into()))
}

#[utoipa::path(get, path="/monitors/{id}/deletion-impact", tag="monitors",
    params(("id"=u64,Path)), responses((status=200,description="Affected physical monitor and decoded results",body=DeletionImpact),(status=404,description="Missing monitor",body=ErrorResponse)))]
pub(crate) async fn monitor_deletion_impact(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> AppResult<Json<DeletionImpact>> {
    let target = parseon_core::ports::DeletionTarget::Monitor(monitor_id(id)?);
    Ok(Json(state.monitors.deletion_impact(target).await?.into()))
}

#[utoipa::path(
    get,
    path = "/healthz",
    tag = "health",
    responses(
        (status = OK, description = "Process is alive", body = Health)
    )
)]
pub(crate) async fn healthz() -> Json<Health> {
    Json(Health { status: "ok" })
}

#[utoipa::path(
    get,
    path = "/readyz",
    tag = "health",
    responses(
        (status = OK, description = "Storage is responding", body = Health),
        (status = SERVICE_UNAVAILABLE, description = "Storage check failed or timed out", body = ErrorResponse)
    )
)]
pub(crate) async fn readyz(State(state): State<AppState>) -> AppResult<Json<Health>> {
    match tokio::time::timeout(std::time::Duration::from_secs(2), state.chains.check_ready()).await
    {
        Ok(Ok(())) => Ok(Json(Health { status: "ok" })),
        _ => Err(AppError::Unavailable),
    }
}

#[utoipa::path(
    get,
    path = "/status",
    tag = "health",
    responses(
        (status = OK, description = "Finalized indexing progress and worker state", body = Status)
    )
)]
pub(crate) async fn status(State(state): State<AppState>) -> Json<Status> {
    Json(Status {
        mode: "finalized",
        chains: state.runtime_status.snapshot().into_iter().map(Into::into).collect(),
    })
}

#[utoipa::path(
    get,
    path = "/metrics",
    tag = "health",
    responses(
        (status = OK, description = "Prometheus metrics", body = String, content_type = "text/plain"),
        (status = INTERNAL_SERVER_ERROR, description = "Metrics encoding error", body = ErrorResponse)
    )
)]
pub(crate) async fn metrics(State(state): State<AppState>) -> AppResult<axum::response::Response> {
    #[cfg(not(feature = "webhook-sink"))]
    let oldest_delivery = None;
    #[cfg(feature = "webhook-sink")]
    let oldest_delivery = if let Some(deliveries) = &state.deliveries {
        let status = deliveries.outbox.status(deliveries.destination).await?;
        Some(status.oldest_enqueued_at.map_or(0, |time| time.timestamp()))
    } else {
        None
    };
    let body = crate::metrics::render_health(
        state.telemetry.render()?,
        &state.runtime_status,
        oldest_delivery,
    )?;
    Ok(([(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], body)
        .into_response())
}

#[utoipa::path(
    post,
    path = "/chains",
    tag = "chains",
    request_body = CreateChain,
    responses(
        (status = OK, description = "Chain registered; an enabled chain's worker starts immediately", body = ChainRow),
        (status = BAD_REQUEST, description = "Invalid RPC endpoint or finalized support", body = ErrorResponse),
        (status = CONFLICT, description = "Chain already registered", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn create_chain(
    State(state): State<AppState>,
    body: Result<Json<CreateChain>, JsonRejection>,
) -> AppResult<Json<ChainRow>> {
    let Json(body) = body?;
    let row = state
        .chains
        .create(CreateChainCommand { rpc_url: body.rpc_url, enabled: body.enabled })
        .await?;
    Ok(Json(row.into()))
}

#[utoipa::path(
    get,
    path = "/chains",
    tag = "chains",
    responses(
        (status = OK, description = "Registered chains ordered by chain ID", body = [ChainRow]),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn list_chains(State(state): State<AppState>) -> AppResult<Json<Vec<ChainRow>>> {
    let rows = state.chains.list().await?;
    Ok(Json(rows.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/chains/{chain_id}",
    tag = "chains",
    params(("chain_id" = u64, Path, description = "EIP-155 chain ID")),
    responses(
        (status = OK, description = "Chain found", body = ChainRow),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn get_chain(
    State(state): State<AppState>,
    Path(chain_id): Path<u64>,
) -> AppResult<Json<ChainRow>> {
    Ok(Json(state.chains.get(chain_id).await?.into()))
}

#[utoipa::path(
    patch,
    path = "/chains/{chain_id}",
    tag = "chains",
    params(("chain_id" = u64, Path, description = "EIP-155 chain ID")),
    request_body = UpdateChain,
    responses(
        (status = OK, description = "Chain updated; enable/disable and RPC URL changes apply to the running worker immediately", body = ChainRow),
        (status = BAD_REQUEST, description = "Invalid update or RPC endpoint", body = ErrorResponse),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn update_chain(
    State(state): State<AppState>,
    Path(chain_id): Path<u64>,
    body: Result<Json<UpdateChain>, JsonRejection>,
) -> AppResult<Json<ChainRow>> {
    let Json(body) = body?;
    let row = state
        .chains
        .update(chain_id, UpdateChainCommand { rpc_url: body.rpc_url, enabled: body.enabled })
        .await?;
    Ok(Json(row.into()))
}

#[utoipa::path(
    delete,
    path = "/chains/{chain_id}",
    tag = "chains",
    params(("chain_id" = u64, Path, description = "EIP-155 chain ID")),
    responses(
        (status = NO_CONTENT, description = "Chain worker stopped and chain data deleted"),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn delete_chain(
    State(state): State<AppState>,
    Path(chain_id): Path<u64>,
) -> AppResult<axum::http::StatusCode> {
    state.chains.delete(chain_id).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/monitors",
    tag = "monitors",
    request_body = CreateMonitor,
    responses(
        (status = OK, description = "Monitor created", body = MonitorRow),
        (status = BAD_REQUEST, description = "Invalid request or ABI signature", body = ErrorResponse),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database or RPC error", body = ErrorResponse)
    )
)]
pub(crate) async fn create_monitor(
    State(state): State<AppState>,
    axum::Extension(limit): axum::Extension<super::access::ScanLimit>,
    body: Result<Json<CreateMonitor>, JsonRejection>,
) -> AppResult<Json<MonitorRow>> {
    let Json(body) = body?;
    let row = state.monitors.create(body.into(), limit.0).await?;
    Ok(Json(row.into()))
}

#[utoipa::path(
    post, path = "/manifests/plan", tag = "monitors", request_body = Manifest,
    responses((status = OK, description = "Estimated finalized coverage and effect on the named monitor", body = ManifestPlan),
        (status = BAD_REQUEST, description = "Invalid manifest", body = ErrorResponse),
        (status = NOT_FOUND, description = "Unknown chain", body = ErrorResponse))
)]
pub(crate) async fn plan_manifest(
    State(state): State<AppState>,
    body: Result<Json<Manifest>, JsonRejection>,
) -> AppResult<Json<ManifestPlan>> {
    let Json(manifest) = body?;
    Ok(Json(
        state
            .monitors
            .plan_manifest(manifest.version, manifest.name, manifest.monitor.into())
            .await?
            .into(),
    ))
}

#[utoipa::path(
    post, path = "/manifests/apply", tag = "monitors", request_body = Manifest,
    responses((status = OK, description = "Created or existing monitor", body = MonitorRow),
        (status = BAD_REQUEST, description = "Invalid manifest or backfill quota exceeded", body = ErrorResponse),
        (status = NOT_FOUND, description = "Unknown chain", body = ErrorResponse),
        (status = CONFLICT, description = "Name already identifies a different definition", body = ErrorResponse))
)]
pub(crate) async fn apply_manifest(
    State(state): State<AppState>,
    axum::Extension(limit): axum::Extension<super::access::ScanLimit>,
    body: Result<Json<Manifest>, JsonRejection>,
) -> AppResult<Json<MonitorRow>> {
    let Json(manifest) = body?;
    Ok(Json(
        state
            .monitors
            .apply_manifest(manifest.version, manifest.name, manifest.monitor.into(), limit.0)
            .await?
            .into(),
    ))
}

#[utoipa::path(
    post,
    path = "/filters/preview",
    tag = "filters",
    request_body = FilterPreviewRequest,
    responses(
        (status = OK, description = "Canonical filter and preview result", body = FilterPreviewResponse),
        (status = BAD_REQUEST, description = "Invalid signature, filter, or sample", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Internal error", body = ErrorResponse)
    )
)]
pub(crate) async fn preview_filter(
    body: Result<Json<FilterPreviewRequest>, JsonRejection>,
) -> AppResult<Json<FilterPreviewResponse>> {
    let Json(body) = body?;
    Ok(Json(
        parseon_core::services::preview_filter(PreviewFilterCommand {
            signature: body.signature,
            filter: body.filter,
            sample: body.sample.into(),
        })?
        .into(),
    ))
}

#[derive(Debug, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct MonitorListQuery {
    pub chain_id: Option<u64>,
}

#[utoipa::path(
    get,
    path = "/monitors",
    tag = "monitors",
    params(MonitorListQuery),
    responses(
        (status = OK, description = "Monitors ordered by ID", body = [MonitorRow]),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn list_monitors(
    State(state): State<AppState>,
    Query(query): Query<MonitorListQuery>,
) -> AppResult<Json<Vec<MonitorRow>>> {
    let rows = state.monitors.list(query.chain_id).await?;
    Ok(Json(rows.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/monitors/{id}",
    tag = "monitors",
    params(("id" = u64, Path, description = "Monitor ID")),
    responses(
        (status = OK, description = "Monitor found", body = MonitorRow),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn get_monitor(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> AppResult<Json<MonitorRow>> {
    let row = state.monitors.get(monitor_id(id)?).await?;
    Ok(Json(row.into()))
}

#[utoipa::path(
    patch,
    path = "/monitors/{id}",
    tag = "monitors",
    params(("id" = u64, Path, description = "Monitor ID")),
    request_body = UpdateMonitor,
    responses(
        (status = OK, description = "Monitor enabled state updated", body = MonitorRow),
        (status = BAD_REQUEST, description = "Invalid request", body = ErrorResponse),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn update_monitor(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    body: Result<Json<UpdateMonitor>, JsonRejection>,
) -> AppResult<Json<MonitorRow>> {
    let Json(body) = body?;
    let row = state.monitors.set_enabled(monitor_id(id)?, body.enabled).await?;
    Ok(Json(row.into()))
}

#[utoipa::path(
    delete,
    path = "/monitors/{id}",
    tag = "monitors",
    params(("id" = u64, Path, description = "Monitor ID")),
    responses(
        (status = NO_CONTENT, description = "Monitor deleted"),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn delete_monitor(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> AppResult<axum::http::StatusCode> {
    state.monitors.delete(monitor_id(id)?).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/monitors/{id}/results",
    tag = "results",
    params(("id" = u64, Path, description = "Monitor ID"), ResultsQuery),
    responses(
        (status = OK, description = "Decoded results ordered by block_number descending", body = MonitorResults),
        (status = BAD_REQUEST, description = "Invalid query parameter", body = ErrorResponse),
        (status = CONFLICT, description = "Stale pagination cursor", body = ErrorResponse),
        (status = NOT_FOUND, description = "Resource missing", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Database error", body = ErrorResponse)
    )
)]
pub(crate) async fn list_monitor_results(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    query: Result<Query<ResultsQuery>, axum::extract::rejection::QueryRejection>,
) -> AppResult<Json<MonitorResults>> {
    let Query(query) = query.map_err(|error| AppError::BadRequest(error.body_text()))?;
    if query.publication == Some(true) {
        return Err(AppError::BadRequest("publication requires a physical revision".into()));
    }
    let (limit, bounds, cursor) = query.into_parts()?;
    let rows = state.monitors.results(monitor_id(id)?, limit, bounds, cursor.as_deref()).await?;
    Ok(Json(rows.into()))
}

#[utoipa::path(post, path = "/monitors/{id}/rebuild", tag = "monitors",
    params(("id"=u64,Path)), responses((status=OK,description="Bounded shadow monitor for this generation",body=MonitorRow),
    (status=CONFLICT,description="Monitor is still active or has no published history",body=ErrorResponse)))]
pub(crate) async fn start_rebuild(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> AppResult<Json<MonitorRow>> {
    Ok(Json(state.monitors.start_rebuild(monitor_id(id)?, None).await?.into()))
}

#[utoipa::path(post, path = "/monitors/{id}/revisions", tag = "monitors",
    params(("id"=u64,Path)), request_body = Manifest,
    responses((status=OK,description="Bounded shadow for the replacement manifest",body=MonitorRow),
    (status=CONFLICT,description="Name, source or range does not match the frozen monitor",body=ErrorResponse)))]
pub(crate) async fn stage_revision(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    body: Result<Json<Manifest>, JsonRejection>,
) -> AppResult<Json<MonitorRow>> {
    let Json(manifest) = body?;
    let replacement = (manifest.version, manifest.name, manifest.monitor.into());
    Ok(Json(state.monitors.start_rebuild(monitor_id(id)?, Some(replacement)).await?.into()))
}

#[derive(serde::Deserialize, utoipa::IntoParams)]
pub(crate) struct PublishQuery {
    #[param(value_type = Option<String>)]
    accept_comparison: Option<parseon_core::B256>,
}

#[utoipa::path(post, path = "/monitors/{id}/revisions/{revision}/compare", tag = "monitors",
    params(("id"=u64,Path),("revision"=u64,Path)), responses((status=OK,description="Counts, SHA-256 digests and exception parity over the frozen range",body=Object),
    (status=CONFLICT,description="Source changed or shadow replay is incomplete",body=ErrorResponse)))]
pub(crate) async fn compare_rebuild(
    State(state): State<AppState>,
    Path((id, revision)): Path<(u64, u64)>,
) -> AppResult<Json<parseon_core::rebuild::Comparison>> {
    Ok(Json(
        state.monitors.compare_rebuild(monitor_id(id)?, monitor_id(revision)?, false, None).await?,
    ))
}

#[utoipa::path(post, path = "/monitors/{id}/revisions/{revision}/publish", tag = "monitors",
    params(("id"=u64,Path),("revision"=u64,Path), PublishQuery), responses((status=OK,description="Comparison and published result revision",body=Object),
    (status=CONFLICT,description="Monitor is incomplete, data differs or generation changed",body=ErrorResponse)))]
pub(crate) async fn publish_rebuild(
    State(state): State<AppState>,
    Path((id, revision)): Path<(u64, u64)>,
    Query(approval): Query<PublishQuery>,
) -> AppResult<Json<parseon_core::rebuild::Comparison>> {
    Ok(Json(
        state
            .monitors
            .compare_rebuild(
                monitor_id(id)?,
                monitor_id(revision)?,
                true,
                approval.accept_comparison,
            )
            .await?,
    ))
}

#[utoipa::path(get, path = "/monitors/{id}/revisions/{revision}/results", tag = "results",
    params(("id"=u64,Path),("revision"=u64,Path),("publication"= Option<bool>,Query,description="Pin the export to the revision switch boundary"), ResultsQuery),
    responses((status=OK,description="Physical revision results. publication=true exports the immutable prefix through the revision switch.",body=MonitorResults),
    (status=BAD_REQUEST,description="Invalid query parameter",body=ErrorResponse),(status=CONFLICT,description="Stale pagination cursor",body=ErrorResponse),
    (status=NOT_FOUND,description="Unknown monitor revision",body=ErrorResponse)))]
pub(crate) async fn revision_results(
    State(state): State<AppState>,
    Path((id, revision)): Path<(u64, u64)>,
    query: Result<Query<ResultsQuery>, axum::extract::rejection::QueryRejection>,
) -> AppResult<Json<MonitorResults>> {
    let Query(query) = query.map_err(|error| AppError::BadRequest(error.body_text()))?;
    let publication = query.publication.unwrap_or(false);
    let (limit, bounds, cursor) = query.into_parts()?;
    Ok(Json(
        state
            .monitors
            .revision_results(
                monitor_id(id)?,
                monitor_id(revision)?,
                limit,
                bounds,
                cursor.as_deref(),
                publication,
            )
            .await?
            .into(),
    ))
}

fn monitor_id(id: u64) -> AppResult<MonitorId> {
    MonitorId::new(id).map_err(|error| AppError::BadRequest(error.to_string()))
}

#[derive(serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct CoverageQuery {
    after_block: Option<u64>,
    limit: Option<u64>,
}

#[utoipa::path(get, path = "/monitors/{id}/coverage", tag = "results",
    params(("id" = u64, Path), CoverageQuery),
    responses((status = OK, description = "Committed ranges in ascending order. Continue after the last through_block.", body = [CoverageRow])))]
pub(crate) async fn list_coverage(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Query(query): Query<CoverageQuery>,
) -> AppResult<Json<Vec<CoverageRow>>> {
    Ok(Json(
        state
            .monitors
            .coverage(
                monitor_id(id)?,
                query.after_block,
                parseon_core::commands::PageLimit::new(query.limit.unwrap_or(50)),
            )
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
    ))
}

#[derive(serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct RejectionQuery {
    after: Option<String>,
    limit: Option<u64>,
}

#[utoipa::path(get, path="/monitors/{id}/rejections", tag="results",
    params(("id"=u64,Path),RejectionQuery),
    responses((status=200,description="Filtered candidate positions in the published revision, in chain order",body=Object),
    (status=400,description="Invalid position",body=ErrorResponse),(status=409,description="Published revision changed",body=ErrorResponse)))]
pub(crate) async fn list_rejections(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Query(query): Query<RejectionQuery>,
) -> AppResult<Json<parseon_core::exception::RejectionPage>> {
    Ok(Json(
        state
            .monitors
            .rejections(
                monitor_id(id)?,
                query.after.as_deref(),
                PageLimit::new(query.limit.unwrap_or(50)),
            )
            .await?,
    ))
}

#[derive(serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct ExceptionQuery {
    after: Option<String>,
    limit: Option<u64>,
    #[serde(default)]
    replay: bool,
}

#[utoipa::path(
    get, path = "/monitors/{id}/exceptions", tag = "results",
    params(("id" = u64, Path, description = "Monitor ID"), ExceptionQuery),
    responses((status = OK, description = "Raw quarantined candidates, unresolved count, next position and optional decoder replay", body = Object),
        (status = BAD_REQUEST, description = "Invalid exception position", body = ErrorResponse))
)]
pub(crate) async fn list_exceptions(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Query(query): Query<ExceptionQuery>,
) -> AppResult<Json<parseon_core::exception::ExceptionPage>> {
    Ok(Json(
        state
            .monitors
            .exceptions(
                monitor_id(id)?,
                query.after,
                parseon_core::commands::PageLimit::new(query.limit.unwrap_or(50)),
                query.replay,
            )
            .await?,
    ))
}
