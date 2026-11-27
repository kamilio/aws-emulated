# Transport only: all metadata, tokens, and role decisions are served by Rust.
import http.client
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

backend = urlsplit(__BACKEND__)

class Proxy(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if not self.path.startswith('/') or self.path.startswith('//'):
            self.send_error(400)
            return
        connection = http.client.HTTPConnection(backend.hostname, backend.port, timeout=10)
        try:
            headers = {key: value for key, value in self.headers.items()
                       if key.lower() not in ('host', 'connection', 'content-length', 'transfer-encoding')}
            connection.request(self.command, backend.path + self.path, headers=headers)
            response = connection.getresponse()
            body = response.read()
            ttl = int(response.getheader('x-aws-emulated-imds-hop-limit', '64'))
            self.connection.setsockopt(socket.IPPROTO_IP, socket.IP_TTL, ttl)
            self.send_response(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ('content-length', 'connection', 'transfer-encoding', 'x-aws-emulated-imds-hop-limit'):
                    self.send_header(key, value)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(body)
        except (OSError, ValueError, http.client.HTTPException):
            self.send_error(503)
        finally:
            connection.close()

    do_PUT = do_GET
    do_HEAD = do_GET
    do_POST = do_GET
    do_DELETE = do_GET

# __METRICS__

ThreadingHTTPServer(('169.254.169.254', 80), Proxy).serve_forever()
