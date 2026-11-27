# DNS transport only. The Rust backend selects zones in this instance's scope.
import http.client
import socketserver
import struct
import threading
from urllib.parse import urlsplit

backend = urlsplit(__BACKEND__)


def read_exact(stream, size):
    data = bytearray()
    while len(data) < size:
        part = stream.recv(size - len(data))
        if not part:
            raise EOFError()
        data.extend(part)
    return bytes(data)


def resolve(packet, tcp):
    connection = http.client.HTTPConnection(backend.hostname, backend.port, timeout=10)
    try:
        connection.request('POST', backend.path + ('?tcp=1' if tcp else ''), packet,
                           {'Content-Type': 'application/dns-message'})
        response = connection.getresponse()
        reply = response.read(65536)
        if response.status != 200 or len(reply) > 65535:
            raise OSError('DNS backend unavailable')
        return reply
    except (OSError, EOFError, http.client.HTTPException):
        # A lost backend must not expose a private query to an upstream resolver.
        return packet[:2] + b'\x81\x82' + b'\x00' * 8 if len(packet) >= 2 else b''
    finally:
        connection.close()


class UDPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        packet, stream = self.request
        reply = resolve(packet, False)
        if reply:
            stream.sendto(reply, self.client_address)


class TCPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(30)
        try:
            while True:
                packet = read_exact(self.request, struct.unpack('!H', read_exact(self.request, 2))[0])
                reply = resolve(packet, True)
                if not reply:
                    return
                self.request.sendall(struct.pack('!H', len(reply)) + reply)
        except (OSError, EOFError):
            pass


class UDPServer(socketserver.ThreadingUDPServer):
    daemon_threads = True
    max_packet_size = 65535


class TCPServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True


with UDPServer(('169.254.169.253', 53), UDPHandler) as udp, TCPServer(('169.254.169.253', 53), TCPHandler) as tcp:
    threading.Thread(target=udp.serve_forever, daemon=True).start()
    tcp.serve_forever()
