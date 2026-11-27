# DNS transport only. The Rust backend selects zones in this instance's scope.
import http.client
import socket
import socketserver
import struct
import threading
from urllib.parse import urlsplit
from contextlib import ExitStack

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


class UDP6Server(UDPServer):
    address_family = socket.AF_INET6


class TCP6Server(TCPServer):
    address_family = socket.AF_INET6


with ExitStack() as stack:
    servers = []
    for address in __ADDRESSES__:
        udp, tcp = (UDP6Server, TCP6Server) if ':' in address else (UDPServer, TCPServer)
        servers.extend([stack.enter_context(udp((address, 53), UDPHandler)),
                        stack.enter_context(tcp((address, 53), TCPHandler))])
    for server in servers[:-1]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    servers[-1].serve_forever()
