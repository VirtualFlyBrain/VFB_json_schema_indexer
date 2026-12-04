import socket
import threading
import unittest

import requests
from urllib3.connection import HTTPConnection

import src.net as net


class TcpKeepaliveTest(unittest.TestCase):

    def test_options_are_in_urllib3_defaults_once(self):
        net.enable_tcp_keepalive()
        net.enable_tcp_keepalive()                                 # idempotent
        defaults = list(HTTPConnection.default_socket_options)
        for option in net.keepalive_socket_options():
            self.assertEqual(1, defaults.count(option), option)
        self.assertIn((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1), defaults)

    def test_a_real_requests_connection_has_keepalive_on(self):
        """Open a real connection with requests and read the options back from the client socket."""
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]

        def serve():
            conn, _ = server.accept()
            conn.recv(65536)
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok")
            conn.recv(1)                                           # hold the connection until the client closes it
            conn.close()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        seen = {}
        original = HTTPConnection.connect

        def connect_and_record(self):
            original(self)
            seen["keepalive"] = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)
            if hasattr(socket, "TCP_KEEPIDLE"):
                seen["idle"] = self.sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE)
                seen["interval"] = self.sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL)
                seen["count"] = self.sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT)

        HTTPConnection.connect = connect_and_record
        try:
            with requests.Session() as session:
                self.assertEqual("ok", session.get(f"http://127.0.0.1:{port}/", timeout=5).text)
        finally:
            HTTPConnection.connect = original
            server.close()
        self.assertTrue(seen.get("keepalive"))
        if hasattr(socket, "TCP_KEEPIDLE"):
            self.assertEqual(net.KEEPALIVE_IDLE_SECONDS, seen["idle"])
            self.assertEqual(net.KEEPALIVE_INTERVAL_SECONDS, seen["interval"])
            self.assertEqual(net.KEEPALIVE_COUNT, seen["count"])


if __name__ == "__main__":
    unittest.main()
