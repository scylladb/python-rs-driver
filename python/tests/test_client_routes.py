"""The client routes wrapper. The Rust driver tests the routing itself."""

from typing import Any

import pytest
from scylla.client_routes import ClientRoutesConfig, ClientRoutesProxy
from scylla.errors import SessionConfigError
from scylla.policies.address_translator import DictAddressTranslator
from scylla.session import SessionBuilder
from scylla.tls import TlsContext


def test_proxy_keeps_its_fields() -> None:
    proxy = ClientRoutesProxy("conn-1")
    assert proxy.connection_id == "conn-1"
    assert proxy.hostname is None

    proxy = ClientRoutesProxy("conn-1", hostname="10.0.0.5")
    assert proxy.hostname == "10.0.0.5"
    assert repr(proxy) == "ClientRoutesProxy(connection_id='conn-1', hostname='10.0.0.5')"


def test_config_keeps_a_snapshot_of_its_proxies() -> None:
    proxy_1, proxy_2 = ClientRoutesProxy("conn-1"), ClientRoutesProxy("conn-2")
    proxies = [proxy_1, proxy_2]
    config = ClientRoutesConfig(proxies)
    assert config.proxies == (proxy_1, proxy_2)

    proxies.clear()
    assert config.proxies == (proxy_1, proxy_2)


def test_config_rejects_no_proxies() -> None:
    with pytest.raises(SessionConfigError):
        ClientRoutesConfig([])


def test_config_rejects_other_types() -> None:
    with pytest.raises(TypeError):
        ClientRoutesConfig(["conn-1"])  # type: ignore[list-item]


def test_builder_returns_the_config() -> None:
    config = ClientRoutesConfig([ClientRoutesProxy("conn-1")])
    builder = SessionBuilder().client_routes(config)
    assert builder.get_config().client_routes is config

    builder.client_routes(None)
    assert builder.get_config().client_routes is None


def with_tls(builder: SessionBuilder) -> SessionBuilder:
    return builder.tls_context(TlsContext())


def with_address_translator(builder: SessionBuilder) -> SessionBuilder:
    return builder.address_translator(DictAddressTranslator({}))


ILLEGAL_COMBINATIONS: list[Any] = [with_tls, with_address_translator]


@pytest.mark.asyncio
@pytest.mark.parametrize("combine", ILLEGAL_COMBINATIONS)
async def test_connect_rejects_illegal_combination(combine: Any) -> None:
    builder = combine(
        SessionBuilder().contact_points("127.0.0.1").client_routes(ClientRoutesConfig([ClientRoutesProxy("conn-1")]))
    )
    with pytest.raises(SessionConfigError):
        await builder.connect()


@pytest.mark.parametrize("combine", ILLEGAL_COMBINATIONS)
def test_connect_legacy_rejects_illegal_combination(combine: Any) -> None:
    builder = combine(
        SessionBuilder().contact_points("127.0.0.1").client_routes(ClientRoutesConfig([ClientRoutesProxy("conn-1")]))
    )
    with pytest.raises(SessionConfigError):
        builder.connect_legacy()
