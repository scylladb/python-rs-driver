# Client Routes (ScyllaDB Cloud Private Connectivity)

When connecting to clusters with ScyllaDB Cloud Private Connectivity,
a ScyllaDB feature provided using AWS PrivateLink or GCP Private Service Connect,
nodes are not reachable at the addresses they broadcast to each other.
Instead, each node is reachable through a proxy endpoint whose address is stored in the
`system.client_routes` table. The driver needs to be told to use this table for routing — that is
what the **Client Routes** feature provides.

## Overview

In a Client Routes setup:

1. Each proxy endpoint is identified by a **connection ID** — a string that the cloud
   infrastructure assigns to a particular PrivateLink / Private Service Connect connection.
2. Ordinary contact points remain required as bootstrap endpoints. On session startup, the driver
   queries `system.client_routes` and filters its rows by the configured connection IDs. The
   resulting hostname or IP address and port replace each node's otherwise unreachable address.
3. The driver subscribes to `CLIENT_ROUTES_CHANGE` events. When the server reports a change, the
   driver reads the affected routes again and updates its routing. It also reads all routes again
   when it opens a new control connection, because it can miss events while it has none.

### Limitations

1. Mixed clusters (with both nodes reachable only through Client Routes and nodes reachable only directly)
   **are not supported**. All nodes must be reachable through Client Routes, in particular have corresponding
   entries in `system.client_routes`; otherwise, the driver will fail to contact them.
2. TLS **is not yet supported**.

## Prerequisites

None. Client Routes are available in every build of the driver.

```{warning}
The Client Routes API is experimental. It can change in a minor release.
```

## Basic usage

```python
from scylla.client_routes import ClientRoutesConfig, ClientRoutesProxy
from scylla.session import Session, SessionBuilder

# The connection ID assigned by your cloud provider for this PrivateLink /
# Private Service Connect connection.
connection_id = "my-connection-id"

# Create a proxy configuration for this connection ID.
proxy = ClientRoutesProxy(connection_id)

# Build a ClientRoutesConfig (at least one proxy is required).
config = ClientRoutesConfig([proxy])

# Build the session. Use the contact point(s) provided by your cloud setup.
session: Session = await (
    SessionBuilder().client_routes(config).contact_points("my-privatelink-endpoint.amazonaws.com:9042").connect()
)
```

## Multiple connection IDs

If your deployment routes traffic through more than one proxy (e.g. one per availability zone),
pass all of them:

```python
from scylla.client_routes import ClientRoutesConfig, ClientRoutesProxy
from scylla.session import Session, SessionBuilder

proxies = [
    ClientRoutesProxy("conn-id-az-1"),
    ClientRoutesProxy("conn-id-az-2"),
]

config = ClientRoutesConfig(proxies)

session: Session = await (
    SessionBuilder()
    .client_routes(config)
    .contact_points(["endpoint-az-1.amazonaws.com:9042", "endpoint-az-2.amazonaws.com:9042"])
    .connect()
)
```

## Overriding the hostname

By default, the hostname for each proxy is read from `system.client_routes`.
You can override it if your environment requires a different DNS name or IP
(e.g. for local testing):

```python
from scylla.client_routes import ClientRoutesConfig, ClientRoutesProxy
from scylla.session import Session, SessionBuilder

proxy = ClientRoutesProxy("my-connection-id", hostname="127.0.0.1")

config = ClientRoutesConfig([proxy])

session: Session = await SessionBuilder().client_routes(config).contact_points("127.0.0.1:9042").connect()
```

## Differences from a regular session

A session with Client Routes supports the same `SessionBuilder` options as a regular session
(compression, authentication, execution profiles, etc.) with two exceptions:

* **Address translation** is managed internally by the Client Routes infrastructure,
  so `address_translator()` cannot be used.
* **TLS** is not yet supported, so `tls_context()` cannot be used.

If either of them is set together with `client_routes()`, `connect()` raises `SessionConfigError`.

## Legacy API

`connect_legacy()` uses the same configuration as `connect()`:

```python
session = (
    SessionBuilder().client_routes(config).contact_points("my-privatelink-endpoint.amazonaws.com:9042").connect_legacy()
)
```

`cassandra-driver` configures Client Routes with `Cluster(client_routes_config=...)`.
Here, use `SessionBuilder.client_routes()` instead. Other differences from `cassandra-driver`:

* The proxy class there is `ClientRouteProxy`, and its override argument is
  `connection_addr_override`. Here, they are `ClientRoutesProxy` and `hostname`.
* Advanced shard awareness is off by default there, but on by default here
  (see [Shard awareness](#shard-awareness)).
* If you omit the contact points there, the driver uses the override addresses as contact points.
  Here, you must always give the contact points.

## Shard awareness

_Advanced shard awareness_ (the driver choosing a source port so that the node assigns a specific
shard to the connection) is enabled by default, as in a regular session. Such connections go to
the node's endpoint from `system.client_routes`, so they reach the requested shard only if that
endpoint forwards the source port to the node's shard-aware port, e.g. with Proxy Protocol v2.
If it does not, the driver notices that connections land on other shards, logs a warning and falls
back to letting the node choose the shard. Use `disallow_shard_aware_port(True)` to skip the
attempts in such deployments.

_Basic shard awareness_ (sending each request to the correct shard) works either way.
