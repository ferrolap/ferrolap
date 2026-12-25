//! `GET /api/cluster/status`。只读集群节点状态，不含凭据或 Secret。
//!
//! 设计：`docs/design/phase1-batch9-slices.md` §6。引擎尚未挂上时与
//! `GET /api/health` 一样返回 503。

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use ferrolap_catalog::{NodeState, RoleSet};
use ferrolap_common::Error;
use serde::Serialize;

use crate::AppState;

/// 集群状态路径。
pub(crate) const CLUSTER_STATUS_PATH: &str = "/api/cluster/status";

#[derive(Serialize)]
struct ClusterStatusBody {
    status: &'static str,
    active_compute_nodes: usize,
    total_nodes: usize,
    distributed_sql_enabled: bool,
    nodes: Vec<ClusterNodeBody>,
}

#[derive(Serialize)]
struct ClusterNodeBody {
    node_id: u64,
    state: &'static str,
    roles: RolesBody,
    addrs: AddrsBody,
    resources: ResourcesBody,
}

#[derive(Serialize)]
struct RolesBody {
    metadata: bool,
    compute: bool,
}

#[derive(Serialize)]
struct AddrsBody {
    rpc: String,
    flight: String,
    mysql: String,
    http: String,
}

#[derive(Serialize)]
struct ResourcesBody {
    cpu_cores: u32,
    memory_bytes: u64,
    cache_bytes: u64,
}

#[derive(Serialize)]
struct ErrorBody {
    status: &'static str,
    message: String,
}

pub(crate) async fn cluster_status(State(state): State<AppState>) -> Response {
    let Some(engine) = state.engine_handle() else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "server is not ready");
    };
    let nodes = match engine.list_registered_nodes().await {
        Ok(nodes) => nodes,
        Err(error) => return metastore_error(&error),
    };
    let active_compute_nodes = nodes
        .iter()
        .filter(|node| node.state == NodeState::Active && node.roles.has_compute())
        .count();
    let body = ClusterStatusBody {
        status: "ok",
        active_compute_nodes,
        total_nodes: nodes.len(),
        distributed_sql_enabled: engine.distributed_sql_enabled(),
        nodes: nodes
            .into_iter()
            .map(|node| ClusterNodeBody {
                node_id: node.node_id.0,
                state: state_name(node.state),
                roles: roles_body(node.roles),
                addrs: AddrsBody {
                    rpc: node.addrs.rpc,
                    flight: node.addrs.flight,
                    mysql: node.addrs.mysql,
                    http: node.addrs.http,
                },
                resources: ResourcesBody {
                    cpu_cores: node.resources.cpu_cores,
                    memory_bytes: node.resources.memory_bytes,
                    cache_bytes: node.resources.cache_bytes,
                },
            })
            .collect(),
    };
    (StatusCode::OK, Json(body)).into_response()
}

fn metastore_error(error: &Error) -> Response {
    let status = if error.retryable() {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    error_response(status, error.message())
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(ErrorBody {
            status: "error",
            message: message.into(),
        }),
    )
        .into_response()
}

fn state_name(state: NodeState) -> &'static str {
    match state {
        NodeState::Joining => "Joining",
        NodeState::Active => "Active",
        NodeState::Draining => "Draining",
        NodeState::Decommissioned => "Decommissioned",
    }
}

fn roles_body(roles: RoleSet) -> RolesBody {
    RolesBody {
        metadata: roles.metadata,
        compute: roles.compute,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ferrolap_catalog::{
        BuildInfo, DEFAULT_NODE_LEASE_TTL, NodeAddrs, NodeInfo, NodeRegistry, NodeResources,
        NodeState, RoleSet,
    };
    use ferrolap_common::{NodeId, OpsMetrics};
    use ferrolap_session::Engine;
    use serde_json::Value;

    use crate::{AppState, HttpLimits, ServingHttp};

    fn serve_unattached() -> ServingHttp {
        let state = AppState::assemble(false, Arc::new(OpsMetrics::new()), HttpLimits::default());
        ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state).unwrap()
    }

    fn serve(engine: &Arc<Engine>) -> ServingHttp {
        let state = AppState::assemble(false, engine.ops_metrics(), HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(engine);
        ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state).unwrap()
    }

    fn exchange(addr: std::net::SocketAddr, request: &str) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    fn request(addr: std::net::SocketAddr, method: &str, path: &str) -> String {
        exchange(
            addr,
            &format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        )
    }

    fn json_body(response: &str) -> Value {
        let body = response.split("\r\n\r\n").nth(1).unwrap_or(response);
        serde_json::from_str(body).unwrap_or_else(|error| panic!("{error}: {response}"))
    }

    fn node(id: u64, roles: RoleSet) -> NodeInfo {
        NodeInfo::joining(
            NodeId(id),
            1_000 + id,
            roles,
            "default",
            NodeAddrs {
                rpc: format!("127.0.0.1:{}", 19000 + id),
                flight: format!("127.0.0.1:{}", 19100 + id),
                mysql: format!("127.0.0.1:{}", 9030 + id),
                http: format!("127.0.0.1:{}", 8030 + id),
            },
            NodeResources {
                cpu_cores: 8,
                memory_bytes: 16 << 30,
                cache_bytes: 4 << 30,
            },
            "az-a",
            BuildInfo {
                version: "0.1.0".into(),
                git_sha: "abc".into(),
            },
        )
    }

    async fn register_active(
        registry: &NodeRegistry<ferrolap_catalog::MemMetaStore>,
        id: u64,
        roles: RoleSet,
    ) {
        let lease = registry
            .register(node(id, roles), Duration::from_secs(600))
            .await
            .unwrap();
        registry
            .mark_active(NodeId(id), 1_000 + id, lease.id)
            .await
            .unwrap();
        let _ = DEFAULT_NODE_LEASE_TTL;
    }

    #[tokio::test]
    async fn unattached_engine_returns_503() {
        let http = serve_unattached();
        let response = request(http.local_addr(), "GET", "/api/cluster/status");
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        let body = json_body(&response);
        assert_eq!(body["status"], "error");
    }

    #[tokio::test]
    async fn standalone_without_nodes_returns_zero_counts() {
        let engine = Arc::new(Engine::open());
        let http = serve(&engine);
        let response = request(http.local_addr(), "GET", "/api/cluster/status");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(
            response
                .to_ascii_lowercase()
                .contains("content-type: application/json"),
            "{response}"
        );
        let body = json_body(&response);
        assert_eq!(body["status"], "ok");
        assert_eq!(body["total_nodes"], 0);
        assert_eq!(body["active_compute_nodes"], 0);
        assert_eq!(body["distributed_sql_enabled"], false);
        assert_eq!(body["nodes"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn registered_nodes_report_states_addresses_and_resources() {
        let meta = Arc::new(ferrolap_catalog::MemMetaStore::new());
        let engine = Arc::new(
            Engine::open_with_config_and_store(
                &ferrolap_common::Config::default(),
                Arc::clone(&meta) as Arc<_>,
            )
            .unwrap(),
        );
        let registry = NodeRegistry::new(meta);
        register_active(&registry, 3, RoleSet::compute_only()).await;
        register_active(&registry, 1, RoleSet::all()).await;
        let lease = registry
            .register(node(2, RoleSet::all()), Duration::from_secs(600))
            .await
            .unwrap();
        registry
            .mark_active(NodeId(2), 1_002, lease.id)
            .await
            .unwrap();
        registry
            .begin_drain(NodeId(2), 1_002, lease.id)
            .await
            .unwrap();

        let http = serve(&engine);
        let response = request(http.local_addr(), "GET", "/api/cluster/status");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let body = json_body(&response);
        assert_eq!(body["status"], "ok");
        assert_eq!(body["total_nodes"], 3);
        assert_eq!(body["active_compute_nodes"], 2);
        let nodes = body["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 3);
        assert_eq!(nodes[0]["node_id"], 1);
        assert_eq!(nodes[1]["node_id"], 2);
        assert_eq!(nodes[2]["node_id"], 3);
        assert_eq!(nodes[0]["state"], "Active");
        assert_eq!(nodes[1]["state"], "Draining");
        assert_eq!(nodes[2]["state"], "Active");
        assert_eq!(nodes[0]["roles"]["metadata"], true);
        assert_eq!(nodes[0]["roles"]["compute"], true);
        assert_eq!(nodes[2]["roles"]["metadata"], false);
        assert_eq!(nodes[2]["roles"]["compute"], true);
        assert_eq!(nodes[1]["addrs"]["rpc"], "127.0.0.1:19002");
        assert_eq!(nodes[1]["addrs"]["flight"], "127.0.0.1:19102");
        assert_eq!(nodes[1]["addrs"]["mysql"], "127.0.0.1:9032");
        assert_eq!(nodes[1]["addrs"]["http"], "127.0.0.1:8032");
        assert_eq!(nodes[0]["resources"]["cpu_cores"], 8);
        assert_eq!(nodes[0]["resources"]["memory_bytes"], 16u64 << 30);
        assert_eq!(nodes[0]["resources"]["cache_bytes"], 4u64 << 30);

        let posted = request(http.local_addr(), "POST", "/api/cluster/status");
        assert!(posted.starts_with("HTTP/1.1 405"), "{posted}");
    }

    #[tokio::test]
    async fn joining_and_decommissioned_keep_their_state_names() {
        let meta = Arc::new(ferrolap_catalog::MemMetaStore::new());
        let engine = Arc::new(
            Engine::open_with_config_and_store(
                &ferrolap_common::Config::default(),
                Arc::clone(&meta) as Arc<_>,
            )
            .unwrap(),
        );
        let registry = NodeRegistry::new(meta);
        registry
            .register(node(4, RoleSet::all()), Duration::from_secs(600))
            .await
            .unwrap();
        let lease = registry
            .register(node(5, RoleSet::metadata_only()), Duration::from_secs(600))
            .await
            .unwrap();
        registry
            .mark_active(NodeId(5), 1_005, lease.id)
            .await
            .unwrap();
        registry
            .begin_drain(NodeId(5), 1_005, lease.id)
            .await
            .unwrap();
        registry
            .mark_decommissioned(NodeId(5), 1_005, lease.id)
            .await
            .unwrap();

        let http = serve(&engine);
        let body = json_body(&request(http.local_addr(), "GET", "/api/cluster/status"));
        assert_eq!(body["total_nodes"], 2);
        assert_eq!(body["active_compute_nodes"], 0);
        let nodes = body["nodes"].as_array().unwrap();
        assert_eq!(nodes[0]["state"], "Joining");
        assert_eq!(nodes[1]["state"], "Decommissioned");
        let _ = NodeState::Joining;
    }
}
