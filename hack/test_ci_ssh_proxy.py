"""Check the real SSH proxy transport against an offline CONNECT server."""
import os
from pathlib import Path
import socketserver
import subprocess
import tempfile
import threading
import unittest


class SSHProxyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.binary = str(Path(cls.temp.name) / 'ci-ssh-proxy')
        subprocess.run(['go', 'build', '-o', cls.binary, str(Path(__file__).with_name('ci-ssh-proxy.go'))], check=True)

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def proxy(self, status):
        received = []
        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                request = []
                while line := self.rfile.readline():
                    request.append(line)
                    if line == b'\r\n': break
                received.extend(request)
                if status != 200:
                    self.wfile.write(b'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n')
                    return
                # Send the SSH banner with the headers, exercising buffered bytes.
                self.wfile.write(b'HTTP/1.1 200 Connection established\r\n\r\nSSH-2.0-fixture\r\n')
                self.wfile.flush()
                data = self.rfile.read()
                self.wfile.write(data)
        server = socketserver.TCPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            env = dict(os.environ, https_proxy=f'http://127.0.0.1:{server.server_address[1]}')
            result = subprocess.run([self.binary, 'ssh.github.com', '443'], input=b'client bytes\x00\xff', capture_output=True, env=env, timeout=10)
            return result, received
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_connect_forwards_both_directions_and_buffered_banner(self):
        result, received = self.proxy(200)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(received[0], b'CONNECT ssh.github.com:443 HTTP/1.1\r\n')
        self.assertEqual(result.stdout, b'SSH-2.0-fixture\r\nclient bytes\x00\xff')

    def test_rejected_connect_fails_visibly(self):
        result, _ = self.proxy(403)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b'proxy CONNECT failed: 403', result.stderr)
        self.assertEqual(result.stdout, b'')


if __name__ == '__main__':
    unittest.main()
