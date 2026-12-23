//! End-to-end Client Routes test through the Python API, the same as the C API test of cpp-rs-driver.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::PyModule;
use scylla::cluster::KnownNode;
use scylla_ccm_bridge::CLUSTER_VERSION;
use scylla_ccm_bridge::client_routes::{
    ClientRoutesCluster, drain_feedback, run_client_routes_test,
};
use scylla_ccm_bridge::cluster::ClusterOptions;
use scylla_ccm_bridge::node::NodeId;
use scylla_ccm_bridge::topology::Topology;

use crate::client_routes::{PyClientRoutesConfig, PyClientRoutesProxy};
use crate::session::PySession;
use crate::session_builder::session_builder;

/// The connection ID that the harness gives to the routes of its only DC.
const CONNECTION_ID: &str = "rust-driver-test-dc1";
const TIMEOUT: Duration = Duration::from_secs(10);

fn cluster_3_nodes() -> ClusterOptions {
    ClusterOptions {
        name: "python_rs_client_routes_3_nodes".to_owned(),
        version: CLUSTER_VERSION.clone(),
        topology: Topology::simple([3]),
        ..ClusterOptions::default()
    }
}

fn contact_point(plc: &ClientRoutesCluster) -> SocketAddr {
    match plc.make_session_builder().config.known_nodes.as_slice() {
        [KnownNode::Hostname(address)] => address.parse().unwrap(),
        other => panic!("expected one contact point, got {other:?}"),
    }
}

/// The same calls as `SessionBuilder().contact_points(...).client_routes(...).connect().result()` in Python.
fn connect(py: Python<'_>, contact_point: SocketAddr) -> PyResult<Py<PySession>> {
    let module = PyModule::new(py, "session_builder")?;
    session_builder(py, &module)?;

    let proxy = py
        .get_type::<PyClientRoutesProxy>()
        .call1((CONNECTION_ID, "127.0.0.1"))?;
    let config = py
        .get_type::<PyClientRoutesConfig>()
        .call1((vec![proxy],))?;
    let contact_points = vec![(contact_point.ip().to_string(), contact_point.port())];

    let session = module
        .getattr("SessionBuilder")?
        .call0()?
        .call_method1("contact_points", (contact_points,))?
        .call_method1("client_routes", (config,))?
        .call_method0("connect")?
        .call_method0("result")?;

    Ok(session.cast_into::<PySession>()?.unbind())
}

fn execute(py: Python<'_>, session: &Py<PySession>, query: &str) -> PyResult<()> {
    session
        .bind(py)
        .call_method1("execute", (query,))?
        .call_method0("result")?;

    Ok(())
}

/// A session with one contact point must reach every node through its route,
/// and it must read the routes again when they change.
///
/// The harness puts a proxy behind each route. The driver does not know the
/// addresses of the proxies, so a query that a proxy sees came through a route.
///
/// `DriverFuture.result()` blocks on the driver's own runtime. Tokio forbids
/// that in async code, so the test needs `block_in_place`. The runtime is
/// multi-threaded, because `block_in_place` requires it and the proxies must
/// run while the test blocks this thread.
#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(600000)]
#[ignore = "needs ccm on PATH, run it with `make test-rust-ccm`"]
#[expect(
    clippy::disallowed_methods,
    reason = "the test thread is not attached to Python"
)]
async fn client_routes_python_api_end_to_end() {
    Python::initialize();

    run_client_routes_test(cluster_3_nodes, async |plc: &mut ClientRoutesCluster| {
        tokio::task::block_in_place(|| run_test(plc))
    })
    .await;
}

fn run_test(plc: &mut ClientRoutesCluster) {
    let runtime = tokio::runtime::Handle::current();
    let session = Python::attach(|py| connect(py, contact_point(plc))).unwrap();

    // The harness posts the routes to one node, so the node that the driver
    // reads them from can still lack them. In that case, the driver
    // connects to the nodes only after it gets CLIENT_ROUTES_CHANGE.
    let rust_session = session.get().core.inner.clone();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test thread is not attached to Python"
    )]
    runtime
        .block_on(plc.wait_for_pools_connected(&rust_session, TIMEOUT))
        .expect("the driver did not connect to every node");

    let mut feedback = plc.setup_query_feedback();
    let mut not_reached: HashSet<NodeId> = feedback.keys().copied().collect();
    assert_eq!(not_reached.len(), 3);

    // The load balancing policy picks a random node for each query, so the
    // number of queries that it takes to reach every node is not fixed.
    let deadline = Instant::now() + TIMEOUT;
    while !not_reached.is_empty() {
        assert!(
            Instant::now() < deadline,
            "no query reached nodes {not_reached:?}"
        );
        Python::attach(|py| execute(py, &session, "SELECT host_id FROM system.local")).unwrap();

        let (queries_per_node, _) = drain_feedback(&mut feedback);
        not_reached.retain(|node| queries_per_node[node] == 0);
    }

    // On CLIENT_ROUTES_CHANGE, the driver must read the routes again.
    let mut requeries = plc.setup_event_requery_detection();
    let control_connections = plc.inject_event(&plc.active_node_ids());
    assert_eq!(control_connections, 1);
    let deadline = Instant::now() + TIMEOUT;
    while drain_feedback(&mut requeries).1 == 0 {
        assert!(
            Instant::now() < deadline,
            "the driver did not read the routes again after CLIENT_ROUTES_CHANGE"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    Python::attach(|py| {
        session
            .bind(py)
            .call_method0("close")?
            .call_method0("result")
            .map(drop)
    })
    .unwrap();
}
