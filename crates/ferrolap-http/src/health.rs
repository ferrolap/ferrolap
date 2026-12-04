//! `GET /api/health`。只有这一条路径，不另拆存活和就绪。

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Serialize;

use crate::AppState;
use crate::readiness::HealthView;

#[derive(Serialize)]
pub(crate) struct HealthBody {
    status: &'static str,
    live: bool,
    ready: bool,
    checks: Checks,
}

#[derive(Serialize)]
pub(crate) struct Checks {
    metastore: &'static str,
    listeners: Listeners,
    shutting_down: bool,
}

#[derive(Serialize)]
pub(crate) struct Listeners {
    http: &'static str,
    mysql: &'static str,
}

impl From<HealthView> for HealthBody {
    fn from(view: HealthView) -> Self {
        Self {
            status: view.status,
            live: view.live,
            ready: view.ready,
            checks: Checks {
                metastore: view.metastore,
                listeners: Listeners {
                    http: view.http_listener,
                    mysql: view.mysql_listener,
                },
                shutting_down: view.shutting_down,
            },
        }
    }
}

pub(crate) async fn health(State(state): State<AppState>) -> (StatusCode, Json<HealthBody>) {
    let view = state.readiness.view();
    let code = if view.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(HealthBody::from(view)))
}
