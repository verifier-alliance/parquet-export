import socket
from unittest import mock

import main


def test_google_conn_sets_tcp_keepalive(monkeypatch):
    monkeypatch.setenv("INSTANCE_CONNECTION_NAME", "project:region:instance")
    sock = socket.socket()
    conn = mock.Mock(_usock=sock)
    with mock.patch.object(main, "Connector") as connector:
        connector.return_value.connect.return_value = conn
        assert main.get_google_conn() is conn
    try:
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE) == 60
    finally:
        sock.close()
