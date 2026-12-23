//! End-to-end Client Routes test through the Python API, on a dry-mode proxy.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use bytes::Bytes;
use pyo3::prelude::*;
use pyo3::types::PyModule;
use scylla::errors::DbError;
use scylla::frame::response::result::{
    CollectionType, ColumnSpec, ColumnType, NativeType, TableSpec,
};
use scylla_proxy::{
    Condition, Node, Proxy, Reaction as _, RequestFrame, RequestOpcode, RequestReaction,
    RequestRule, ResponseFrame,
};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::client_routes::{PyClientRoutesConfig, PyClientRoutesProxy};
use crate::session::PySession;
use crate::session_builder::session_builder;

const CONNECTION_ID: &str = "python-rs-test";
const HOST_ID: Uuid = Uuid::from_u128(0x1234);
const PORT: u16 = 9042;

/// The route gives this address, so the driver connects through a route only
/// if it applies the hostname override from the Python config.
const ROUTE_ADDRESS: &str = "not-resolvable.invalid";

/// The driver sends this query only through a connection pool.
const USER_QUERY: &str = "INSERT INTO ks.t (a) VALUES (1)";

/// The prepared IDs that the proxy gives to the metadata queries.
const LOCAL_ID: &[u8] = b"local";
const PEERS_ID: &[u8] = b"peers";
const ROUTES_ID: &[u8] = b"routes";

/// The requests that one proxy node got.
type RequestLog = mpsc::UnboundedReceiver<(RequestOpcode, Bytes)>;

fn spec<'a>(table: &'a str, name: &'a str, typ: ColumnType<'a>) -> ColumnSpec<'a> {
    ColumnSpec::borrowed(name, typ, TableSpec::borrowed("system", table))
}

fn collection(typ: CollectionType<'static>) -> ColumnType<'static> {
    ColumnType::Collection { frozen: false, typ }
}

fn native(typ: NativeType) -> Box<ColumnType<'static>> {
    Box::new(ColumnType::Native(typ))
}

fn peers_specs(table: &'static str) -> Vec<ColumnSpec<'static>> {
    vec![
        spec(table, "host_id", ColumnType::Native(NativeType::Uuid)),
        spec(table, "rpc_address", ColumnType::Native(NativeType::Inet)),
        spec(table, "data_center", ColumnType::Native(NativeType::Text)),
        spec(table, "rack", ColumnType::Native(NativeType::Text)),
        spec(
            table,
            "tokens",
            collection(CollectionType::Set(native(NativeType::Text))),
        ),
    ]
}

fn local_specs() -> Vec<ColumnSpec<'static>> {
    let mut specs = peers_specs("local");
    specs.push(spec(
        "local",
        "cluster_name",
        ColumnType::Native(NativeType::Text),
    ));
    specs
}

fn routes_specs() -> Vec<ColumnSpec<'static>> {
    let table = "client_routes";
    vec![
        spec(table, "connection_id", ColumnType::Native(NativeType::Text)),
        spec(table, "host_id", ColumnType::Native(NativeType::Uuid)),
        spec(table, "address", ColumnType::Native(NativeType::Text)),
        spec(table, "port", ColumnType::Native(NativeType::Int)),
        spec(table, "tls_port", ColumnType::Native(NativeType::Int)),
    ]
}

/// The bind markers of `WHERE connection_id IN ? AND host_id IN ?`.
fn routes_bind_specs() -> Vec<ColumnSpec<'static>> {
    let table = "client_routes";
    vec![
        spec(
            table,
            "connection_id",
            collection(CollectionType::List(native(NativeType::Text))),
        ),
        spec(
            table,
            "host_id",
            collection(CollectionType::List(native(NativeType::Uuid))),
        ),
    ]
}

fn contains(body: &[u8], text: &str) -> bool {
    body.windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// The ID at the start of an EXECUTE body.
fn prepared_id(body: &[u8]) -> &[u8] {
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    &body[2..2 + len]
}

fn error(frame: &RequestFrame, message: &str) -> ResponseFrame {
    ResponseFrame::forged_error(frame.params, DbError::ServerError, Some(message)).unwrap()
}

fn prepare(frame: &RequestFrame) -> ResponseFrame {
    let (id, bind_specs, result_specs) = if contains(&frame.body, "system.local") {
        (LOCAL_ID, vec![], local_specs())
    } else if contains(&frame.body, "system.peers") {
        (PEERS_ID, vec![], peers_specs("peers"))
    } else if contains(&frame.body, "system.client_routes") {
        let bind_markers = frame.body.iter().filter(|&&byte| byte == b'?').count();
        let mut bind_specs = routes_bind_specs();
        bind_specs.truncate(bind_markers);
        (ROUTES_ID, bind_specs, routes_specs())
    } else {
        return error(frame, "unexpected PREPARE");
    };

    ResponseFrame::forged_prepared(frame.params, id, &bind_specs, &result_specs).unwrap()
}

/// The fake cluster has one node with the ID `HOST_ID`, and one route to it.
fn execute(frame: &RequestFrame, ip: IpAddr) -> ResponseFrame {
    let params = frame.params;

    match prepared_id(&frame.body) {
        LOCAL_ID => {
            let row = (HOST_ID, ip, "dc1", "rack1", vec!["0"], "test");
            ResponseFrame::forged_rows(params, &local_specs(), [row], None).unwrap()
        }
        PEERS_ID => {
            let rows: [(Uuid, IpAddr, &str, &str, Vec<&str>); 0] = [];
            ResponseFrame::forged_rows(params, &peers_specs("peers"), rows, None).unwrap()
        }
        ROUTES_ID => {
            let row = (
                CONNECTION_ID,
                HOST_ID,
                ROUTE_ADDRESS,
                i32::from(PORT),
                None::<i32>,
            );
            ResponseFrame::forged_rows(params, &routes_specs(), [row], None).unwrap()
        }
        _ => error(frame, "unexpected EXECUTE"),
    }
}

/// A dry-mode node that answers the handshake, the metadata queries and `USER_QUERY`.
fn node(ip: IpAddr) -> (Node, RequestLog) {
    let (log_tx, log) = mpsc::unbounded_channel();

    let respond = move |frame: RequestFrame| {
        let _ = log_tx.send((frame.opcode, frame.body.clone()));

        match frame.opcode {
            RequestOpcode::Options => {
                ResponseFrame::forged_supported(frame.params, &Default::default()).unwrap()
            }
            RequestOpcode::Startup | RequestOpcode::Register => {
                ResponseFrame::forged_ready(frame.params)
            }
            RequestOpcode::Prepare => prepare(&frame),
            RequestOpcode::Execute => execute(&frame, ip),
            RequestOpcode::Query if contains(&frame.body, USER_QUERY) => {
                ResponseFrame::forged_void(frame.params)
            }
            _ => error(&frame, "unexpected request"),
        }
    };

    let rules = vec![RequestRule(
        Condition::True,
        RequestReaction::forge_response(Arc::new(respond)),
    )];
    let node = Node::builder()
        .proxy_address(SocketAddr::new(ip, PORT))
        .request_rules(rules)
        .build_dry_mode();

    (node, log)
}

/// The same calls as `SessionBuilder().contact_points(...).client_routes(...).connect().result()` in Python.
fn connect(py: Python<'_>, contact_point: IpAddr, routed: IpAddr) -> PyResult<Py<PySession>> {
    let module = PyModule::new(py, "session_builder")?;
    session_builder(py, &module)?;

    let proxy = py
        .get_type::<PyClientRoutesProxy>()
        .call1((CONNECTION_ID, routed.to_string()))?;
    let config = py
        .get_type::<PyClientRoutesConfig>()
        .call1((vec![proxy],))?;
    let contact_points = vec![(contact_point.to_string(), PORT)];

    let session = module
        .getattr("SessionBuilder")?
        .call0()?
        .call_method1("contact_points", (contact_points,))?
        .call_method1("fetch_schema_metadata", (false,))?
        .call_method1("client_routes", (config,))?
        .call_method0("connect")?
        .call_method0("result")?;

    Ok(session.cast_into::<PySession>()?.unbind())
}

fn run_user_query(py: Python<'_>, session: &Py<PySession>) -> PyResult<()> {
    let session = session.bind(py);
    session
        .call_method1("execute", (USER_QUERY,))?
        .call_method0("result")?;
    session.call_method0("close")?.call_method0("result")?;

    Ok(())
}

fn requests(mut log: RequestLog) -> Vec<(RequestOpcode, Bytes)> {
    std::iter::from_fn(|| log.try_recv().ok()).collect()
}

fn user_queries(requests: &[(RequestOpcode, Bytes)]) -> usize {
    requests
        .iter()
        .filter(|(opcode, body)| *opcode == RequestOpcode::Query && contains(body, USER_QUERY))
        .count()
}

/// The driver must read the routes of the configured connection ID, and it
/// must send queries to the node through its route.
///
/// The contact point is one proxy node. The route of the only node in the
/// cluster leads to another proxy node.
///
/// `DriverFuture.result()` blocks on the driver's own runtime. Tokio forbids
/// that in async code, so the test needs `block_in_place`. The runtime is
/// multi-threaded, because `block_in_place` requires it and the proxy must
/// run while the test blocks this thread.
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::disallowed_methods,
    reason = "the test thread is not attached to Python"
)]
async fn client_routes_python_api_end_to_end() {
    Python::initialize();

    let contact_point = scylla_proxy::get_exclusive_local_address();
    let routed = scylla_proxy::get_exclusive_local_address();
    let (contact_node, contact_log) = node(contact_point);
    let (routed_node, routed_log) = node(routed);
    let proxy = Proxy::new([contact_node, routed_node]).run().await.unwrap();

    tokio::task::block_in_place(|| {
        Python::attach(|py| {
            let session = connect(py, contact_point, routed)?;
            run_user_query(py, &session)
        })
    })
    .unwrap();

    // The session closed its connections, so the proxy returns `DriverDisconnected`.
    let _ = proxy.finish().await;

    let contact_requests = requests(contact_log);
    let routed_requests = requests(routed_log);

    let routes_queried = contact_requests.iter().any(|(opcode, body)| {
        *opcode == RequestOpcode::Execute
            && prepared_id(body) == ROUTES_ID
            && contains(body, CONNECTION_ID)
    });
    assert!(
        routes_queried,
        "the driver did not read the routes of {CONNECTION_ID}"
    );
    assert_eq!(
        user_queries(&routed_requests),
        1,
        "the query did not go through the route"
    );
    assert_eq!(
        user_queries(&contact_requests),
        0,
        "the query went to the contact point"
    );
}
