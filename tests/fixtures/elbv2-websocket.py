"""Small stdlib-only WebSocket echo app for the offline EC2 guest test."""
import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import struct


class Echo(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_GET(self):
        if self.headers.get('Upgrade', '').lower() != 'websocket':
            self.send_response(200); self.send_header('Content-Length', '2'); self.end_headers(); self.wfile.write(b'ok')
            return
        key = self.headers['Sec-WebSocket-Key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
        self.send_response(101); self.send_header('Connection', 'Upgrade'); self.send_header('Upgrade', 'websocket')
        self.send_header('Sec-WebSocket-Accept', base64.b64encode(hashlib.sha1(key.encode()).digest()).decode()); self.end_headers()
        self.frame(1, Path('/srv/app/boot-id').read_bytes().strip())
        try:
            while True:
                first, second = self.read_exact(2); length = second & 127
                if length == 126: length = struct.unpack('!H', self.read_exact(2))[0]
                if length == 127: length = struct.unpack('!Q', self.read_exact(8))[0]
                if length > 4 * 1024 * 1024 or not second & 128 or not first & 128: return
                mask = self.read_exact(4); payload = self.read_exact(length)
                payload = bytes(byte ^ mask[i % 4] for i, byte in enumerate(payload))
                opcode = first & 15
                self.frame(10 if opcode == 9 else opcode, payload)
                if opcode == 8: return
        except (EOFError, OSError): pass
        finally: self.close_connection = True

    def read_exact(self, length):
        data = self.rfile.read(length)
        if len(data) != length: raise EOFError
        return data

    def frame(self, opcode, payload):
        length = len(payload)
        header = bytes([128 | opcode, length]) if length < 126 else bytes([128 | opcode, 126]) + struct.pack('!H', length) if length < 65536 else bytes([128 | opcode, 127]) + struct.pack('!Q', length)
        self.wfile.write(header + payload); self.wfile.flush()


ThreadingHTTPServer(('0.0.0.0', 8080), Echo).serve_forever()
