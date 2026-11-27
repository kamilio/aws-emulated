#!/bin/sh
set -eu
mkdir -p /srv/app
cat > /srv/app/metrics-app.py <<'PY'
import json, pathlib, subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

workers = []
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        if self.path == '/busy' and not workers:
            workers.extend(subprocess.Popen(['python3', '-c', 'while True: pass']) for _ in range(2))
        if self.path == '/idle':
            for worker in workers: worker.terminate()
            for worker in workers: worker.wait()
            workers.clear()
        data = b'x' * 1048576 if self.path == '/bytes' else json.dumps({'boot': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(), 'busy': bool(workers), 'collector': 'def metrics():' in pathlib.Path('/var/lib/aws-emulated/imds.py').read_text()}).encode()
        self.send_response(200); self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_POST(self):
        size = int(self.headers.get('Content-Length', 0))
        data = json.dumps({'received': len(self.rfile.read(size))}).encode()
        self.send_response(200); self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
ThreadingHTTPServer(('0.0.0.0', 8080), Handler).serve_forever()
PY
cat > /etc/systemd/system/metrics-app.service <<'UNIT'
[Unit]
After=network.target
[Service]
ExecStart=/usr/bin/python3 /srv/app/metrics-app.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable metrics-app.service
sync
systemctl start metrics-app.service
