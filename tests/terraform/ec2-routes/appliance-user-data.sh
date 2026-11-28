#!/bin/sh
set -eu
mkdir -p /srv/appliance
cat /proc/sys/kernel/random/uuid > /srv/appliance/identity
cat > /srv/appliance/server.py <<'PY'
import http.server,json,pathlib,urllib.parse
identity=pathlib.Path('/srv/appliance/identity').read_text().strip()
class Handler(http.server.BaseHTTPRequestHandler):
 def log_message(self,*args):pass
 def do_GET(self):
  query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
  if self.path.startswith('/forward'):
   pathlib.Path('/proc/sys/net/ipv4/ip_forward').write_text('1' if query.get('enabled')==['1'] else '0')
  rows=pathlib.Path('/proc/net/snmp').read_text().splitlines()
  ip=dict(zip(rows[0].split()[1:],map(int,rows[1].split()[1:])))
  body=json.dumps({'identity':identity,'forwarded':ip['ForwDatagrams']}).encode()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()
PY
cat > /srv/appliance/start.sh <<'BOOT'
#!/bin/sh
set -eu
echo 1 > /proc/sys/net/ipv4/ip_forward
for conf in /proc/sys/net/ipv4/conf/*; do
 echo 0 > "$conf/rp_filter"
 echo 0 > "$conf/send_redirects"
done
exec /usr/bin/python3 /srv/appliance/server.py
BOOT
cat > /etc/systemd/system/appliance.service <<'UNIT'
[Unit]
Wants=network-online.target
After=network-online.target
[Service]
ExecStart=/bin/sh /srv/appliance/start.sh
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable appliance.service
sync
systemctl start appliance.service
