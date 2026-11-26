#!/bin/sh
set -eu
mkdir -p /srv/app
if [ ! -f /srv/app/root-identity ]; then cat /proc/sys/kernel/random/uuid > /srv/app/root-identity; fi
cat > /srv/app/app.py <<'APPLICATION'
import json, os, subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

def devices():
    return json.loads(subprocess.check_output(['lsblk', '--json', '--nodeps', '--bytes', '--output', 'NAME,SERIAL,SIZE']))['blockdevices']

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def reply(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        self.reply(200, {'devices': devices(), 'root_identity': Path('/srv/app/root-identity').read_text().strip()})
    def do_POST(self):
        try:
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            volume = request['volume']
            disk = next(d for d in devices() if d['serial'] == volume)
            path = '/dev/' + disk['name']
            mount = Path('/srv/data') / volume
            mount.mkdir(parents=True, exist_ok=True)
            op = request['op']
            if op == 'format':
                subprocess.run(['mkfs.ext4', '-F', path], check=True, capture_output=True, timeout=60)
                value = {'formatted': True}
            elif op == 'mount':
                subprocess.run(['mount', path, str(mount)], check=True, capture_output=True, timeout=15)
                value = {'mounted': True}
            elif op == 'unmount':
                subprocess.run(['umount', str(mount)], check=True, capture_output=True, timeout=15)
                value = {'mounted': False}
            elif op in ['write', 'read']:
                assert os.path.ismount(mount), 'Volume must be mounted'
                if op == 'write':
                    with (mount / 'payload').open('w') as output:
                        output.write(request['value'])
                        output.flush()
                        os.fsync(output.fileno())
                    os.sync()
                value = {'value': (mount / 'payload').read_text()}
            else:
                raise ValueError('Unknown operation')
            self.reply(200, value)
        except Exception as error:
            self.reply(500, {'error': str(error)})
ThreadingHTTPServer(('0.0.0.0', 8080), Handler).serve_forever()
APPLICATION
cat > /etc/systemd/system/ebs-app.service <<'UNIT'
[Unit]
After=network.target
[Service]
ExecStart=/usr/bin/python3 /srv/app/app.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now ebs-app.service
