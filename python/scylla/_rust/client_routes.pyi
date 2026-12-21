from collections.abc import Sequence

class ClientRoutesProxy:
    """
    One private endpoint connection (AWS PrivateLink or GCP Private Service Connect).

    The driver reads the rows of ``system.client_routes`` that have this
    connection ID, and connects to each node through the address and port
    that the row gives.

    Experimental: this API can change in a minor release.
    """

    def __init__(self, connection_id: str, hostname: str | None = None) -> None:
        """
        Parameters
        ----------
        connection_id : str
            The Client Routes Connection ID that ScyllaDB Cloud gives for the connection.
        hostname : str | None
            The address to use in place of the one in ``system.client_routes``.
            Use it for tests or when the endpoint address from the table is not
            reachable from the client.
        """

    @property
    def connection_id(self) -> str: ...
    @property
    def hostname(self) -> str | None: ...

class ClientRoutesConfig:
    """
    The private endpoint connections that the session routes its connections through.

    Pass it to :meth:`~scylla.session.SessionBuilder.client_routes`.

    Experimental: this API can change in a minor release.
    """

    def __init__(self, proxies: Sequence[ClientRoutesProxy]) -> None:
        """
        Parameters
        ----------
        proxies : Sequence[ClientRoutesProxy]
            One or more connections.

        Raises
        ------
        SessionConfigError
            If ``proxies`` is empty.
        """

    @property
    def proxies(self) -> Sequence[ClientRoutesProxy]:
        """The sequence given to the constructor. Changes to it after construction have no effect on the session."""
