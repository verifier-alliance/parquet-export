import socket
import ssl
from unittest import mock

import pg8000
import pytest

import main


def make_tls_socket():
    # The Cloud SQL connector gives pg8000 a TLS socket.
    context = ssl.create_default_context()
    return context.wrap_socket(socket.socket(socket.AF_INET, socket.SOCK_STREAM), server_hostname="db")


def test_google_conn_sets_keepalive_and_timeout_on_the_socket(monkeypatch):
    monkeypatch.setenv("INSTANCE_CONNECTION_NAME", "project:region:instance")
    sock = make_tls_socket()
    conn = mock.Mock(_usock=sock)
    with mock.patch.object(main, "Connector") as connector:
        connector.return_value.connect.return_value = conn
        assert main.get_google_conn() is conn

    try:
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE) == main.TCP_KEEPIDLE_SECONDS
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL) == main.TCP_KEEPINTVL_SECONDS
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT) == main.TCP_KEEPCNT
        assert sock.gettimeout() == main.SOCKET_READ_TIMEOUT_SECONDS
    finally:
        sock.close()


def test_read_on_a_silent_connection_raises():
    # A peer that accepts and then sends nothing. The read must end with an error, not block.
    server = socket.create_server(("127.0.0.1", 0))
    client = socket.create_connection(server.getsockname())
    peer, _ = server.accept()
    try:
        main.set_socket_options(client)
        client.settimeout(0.2)
        # pg8000 raises the socket error (TimeoutError) or its own InterfaceError.
        with pytest.raises((OSError, pg8000.InterfaceError)):
            pg8000.core._read(client.makefile(mode="rwb"), 5)
    finally:
        client.close()
        peer.close()
        server.close()
