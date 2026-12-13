use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::api::dto::ErrorResponse;

#[derive(Debug, thiserror::Error)]
pub(crate) enum AppError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    InvalidFilter(String),
    #[error("{0}")]
    StaleCursor(String),
    #[error("block source unavailable")]
    SourceUnavailable,
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
    #[error("storage unavailable")]
    Unavailable,
    #[error(transparent)]
    Internal(anyhow::Error),
}

impl From<JsonRejection> for AppError {
    fn from(error: JsonRejection) -> Self {
        Self::BadRequest(error.body_text())
    }
}

impl From<anyhow::Error> for AppError {
    fn from(error: anyhow::Error) -> Self {
        use parseon_core::ports::storage::RegistryError;
        if let Some(page) = error.downcast_ref::<parseon_core::results::PageError>() {
            return match page {
                parseon_core::results::PageError::Invalid(_) => Self::BadRequest(page.to_string()),
                parseon_core::results::PageError::Stale => Self::StaleCursor(page.to_string()),
            };
        }
        if let Some(registry) = error.downcast_ref::<RegistryError>() {
            return match registry {
                RegistryError::NotFound(_) => Self::NotFound(registry.to_string()),
                RegistryError::Conflict(_) => Self::Conflict(registry.to_string()),
            };
        }
        if let Some(retention) =
            error.downcast_ref::<parseon_core::ports::sink::RetentionExceeded>()
        {
            return Self::Conflict(format!(
                "{retention}. Retry after the queue drains or raise WEBHOOK_RETENTION_BYTES."
            ));
        }
        if let Some(filter) = error.downcast_ref::<parseon_core::services::InvalidFilter>() {
            return Self::InvalidFilter(filter.to_string());
        }
        if error.downcast_ref::<parseon_core::ports::BlockSourceRequestError>().is_some() {
            return Self::SourceUnavailable;
        }
        if error.downcast_ref::<parseon_core::services::InvalidCommand>().is_some() {
            Self::BadRequest(error.to_string())
        } else {
            Self::Internal(error)
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, error) = match self {
            Self::BadRequest(error) => (StatusCode::BAD_REQUEST, "invalid_request", error),
            Self::StaleCursor(message) => (StatusCode::CONFLICT, "stale_cursor", message),
            Self::InvalidFilter(message) => (StatusCode::BAD_REQUEST, "invalid_filter", message),
            Self::SourceUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "source_unavailable",
                "block source unavailable".into(),
            ),
            Self::NotFound(message) => (StatusCode::NOT_FOUND, "not_found", message),
            Self::Conflict(message) => (StatusCode::CONFLICT, "conflict", message),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
                "storage unavailable".into(),
            ),
            Self::Internal(error) => {
                tracing::error!(error = %error, "request failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "internal server error".into(),
                )
            }
        };
        (status, Json(ErrorResponse { code, error })).into_response()
    }
}

pub(crate) type AppResult<T> = Result<T, AppError>;
