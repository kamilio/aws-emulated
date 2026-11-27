#!/bin/sh
set -eu
mkdir -p /srv/app
printf 'Terraform launched a real Linux application\n' > /srv/app/index.html
cat /proc/sys/kernel/random/uuid > /srv/app/identity
cat > /srv/app/server.py <<'PYTHON'
import http.server, json, os, pathlib
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body=json.dumps(dict(boot=pathlib.Path('/proc/sys/kernel/random/boot_id').read_text(), cpus=os.cpu_count(), cores=len({p.read_text() for p in pathlib.Path('/sys/devices/system/cpu').glob('cpu[0-9]*/topology/core_id')}), memory=int(pathlib.Path('/proc/meminfo').read_text().splitlines()[0].split()[1]), identity=pathlib.Path('/srv/app/identity').read_text())).encode()
        self.send_response(200); self.end_headers(); self.wfile.write(body)
os.sync()
http.server.HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
PYTHON
sync
cat > /etc/systemd/system/local-app.service <<'UNIT'
[Unit]
After=network.target
[Service]
ExecStart=/usr/bin/python3 /srv/app/server.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now local-app.service
echo AWS_MOCK_USER_DATA_COMPLETED > /dev/ttyS0
