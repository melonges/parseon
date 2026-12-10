use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use parseon_core::B256;
use parseon_core::ports::sink::{DeadLetter, Outbox};
use serde::Deserialize;

use super::AppState;
use crate::error::{AppError, AppResult};

#[derive(Clone)]
pub(super) struct Deliveries {
    pub outbox: Arc<dyn Outbox>,
    pub destination: B256,
}

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(super) struct DeadLetterQuery {
    after: Option<String>,
}

#[utoipa::path(get, path="/deliveries",tag="deliveries",responses((status=200,description="Pending payload bytes, jobs, oldest enqueue time and blocked subscriptions",body=Object)))]
pub(super) async fn status(
    State(state): State<AppState>,
) -> AppResult<Json<parseon_core::ports::sink::OutboxStatus>> {
    let deliveries = state.deliveries.ok_or(AppError::Unavailable)?;
    Ok(Json(deliveries.outbox.status(deliveries.destination).await?))
}

#[utoipa::path(get, path="/deliveries/dead", tag="deliveries", params(DeadLetterQuery),
    responses((status=200,description="Up to 100 blocked subscription heads ordered by subscription",body=[Object])))]
pub(super) async fn list(
    State(state): State<AppState>,
    Query(query): Query<DeadLetterQuery>,
) -> AppResult<Json<Vec<DeadLetter>>> {
    let deliveries = state.deliveries.ok_or(AppError::Unavailable)?;
    Ok(Json(
        deliveries
            .outbox
            .dead_letters(deliveries.destination, query.after.as_deref().unwrap_or(""))
            .await?,
    ))
}

#[utoipa::path(post, path="/deliveries/{subscription}/{sequence}/redrive", tag="deliveries",
    params(("subscription"=String,Path),("sequence"=i64,Path)),
    responses((status=204,description="Blocked delivery queued for retry"),(status=404,description="No matching dead letter")))]
pub(super) async fn redrive(
    State(state): State<AppState>,
    Path((subscription, sequence)): Path<(String, i64)>,
) -> AppResult<StatusCode> {
    let deliveries = state.deliveries.ok_or(AppError::Unavailable)?;
    let queued = deliveries.outbox.redrive(deliveries.destination, &subscription, sequence).await?;
    Ok(if queued { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND })
}
