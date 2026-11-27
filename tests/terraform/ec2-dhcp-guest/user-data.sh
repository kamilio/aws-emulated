#!/bin/sh
set -eu
mkdir -p /srv/app
cat /proc/sys/kernel/random/uuid > /srv/app/identity
cat > /srv/app/server.py <<'PYTHON'
import http.server,json,pathlib,socket,struct,threading,subprocess,os,time,urllib.request,urllib.error
queries=[]
def dns(bind):
 server=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);server.bind((bind,53))
 while True:
  packet,peer=server.recvfrom(4096)
  try:
   pos=12;labels=[]
   while packet[pos]:
    size=packet[pos];labels.append(packet[pos+1:pos+1+size].decode());pos+=size+1
   name='.'.join(labels);queries.append([name,bind])
   kind=struct.unpack('!H',packet[pos+1:pos+3])[0]
   address={('127.0.0.1','api.development.internal'):'203.0.113.77',('127.0.0.1','api.--help'):'203.0.113.77',('127.0.0.2','api.staging.internal'):'203.0.113.88'}.get((bind,name))
   answer=b''
   if address and kind==1:answer=struct.pack('!HHHIH',0xc00c,1,1,10,4)+socket.inet_aton(address)
   response=packet[:2]+struct.pack('!HHHHH',0x8180 if address else 0x8183,1,bool(answer),0,0)+packet[12:pos+5]+answer
   server.sendto(response,peer)
  except (IndexError,UnicodeError,ValueError,struct.error):pass
for bind in ['127.0.0.1','127.0.0.2']:threading.Thread(target=dns,args=(bind,),daemon=True).start()
checks={'requests':0,'failures':0}
def metadata_probe():
 opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
 while True:
  try:
   with opener.open('http://169.254.169.254/latest/meta-data/instance-id',timeout=2) as response:status=response.status
  except urllib.error.HTTPError as error:status=error.code
  except OSError:status=0
  checks['requests']+=1
  if status!=403:checks['failures']+=1
  time.sleep(0.02)
threading.Thread(target=metadata_probe,daemon=True).start()
class Handler(http.server.BaseHTTPRequestHandler):
 protocol_version='HTTP/1.1'
 def do_POST(self):
  marker=pathlib.Path('/srv/app/reject-reload')
  if self.path=='/reject-reload':marker.touch()
  elif self.path=='/allow-reload':marker.unlink(missing_ok=True)
  else:self.send_error(404);return
  self.send_response(204);self.send_header('Content-Length','0');self.end_headers()
 def do_GET(self):
  data={'identity':pathlib.Path('/srv/app/identity').read_text(),'resolv':pathlib.Path('/etc/resolv.conf').read_text()}
  data.update(boot_id=pathlib.Path('/proc/sys/kernel/random/boot_id').read_text(),pid=os.getpid(),networkd_pid=subprocess.check_output(['systemctl','show','-p','MainPID','--value','systemd-networkd'],text=True).strip())
  try:data['resolved']=socket.gethostbyname('api')
  except OSError as error:data['error']=str(error)
  try:
   with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://169.254.169.254/latest/meta-data/instance-id',timeout=2) as response:data['metadata_status']=response.status
  except urllib.error.HTTPError as error:data['metadata_status']=error.code
  except OSError as error:data['metadata_error']=str(error)
  data['queries']=list(queries)
  data['metadata_checks']=dict(checks)
  failures=pathlib.Path('/srv/app/reload-failures')
  data['failed_reloads']=len(failures.read_text().splitlines()) if failures.exists() else 0
  data['pending_dns']=pathlib.Path('/run/aws-emulated-dns-pending').exists()
  if self.path=='/debug':
   data['network']={str(p):p.read_text() for root in ['/etc/systemd/network','/run/systemd/network'] for p in pathlib.Path(root).rglob('*') if p.is_file()}
   data['cloud_log']=pathlib.Path('/var/log/cloud-init-output.log').read_text()
   data['status']=subprocess.run(['networkctl','status','--no-pager'],capture_output=True,text=True).stdout
  body=json.dumps(data).encode()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()
PYTHON
cat > /etc/systemd/system/local-app.service <<'UNIT'
[Unit]
Wants=network-online.target
After=network-online.target
[Service]
ExecStart=/usr/bin/python3 /srv/app/server.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
# Fault injection is limited to this fixture's periodic DNS reload command.
mkdir -p /srv/app/bin /etc/systemd/system/aws-emulated-dns.service.d
cat > /srv/app/bin/resolvectl <<'RELOAD'
#!/bin/sh
if [ -e /srv/app/reject-reload ]; then
  echo failed >> /srv/app/reload-failures
  exit 1
fi
exec /usr/bin/resolvectl "$@"
RELOAD
chmod +x /srv/app/bin/resolvectl
cat > /etc/systemd/system/aws-emulated-dns.service.d/test.conf <<'DNS'
[Service]
Environment=PATH=/srv/app/bin:/usr/sbin:/usr/bin:/sbin:/bin
DNS
systemctl daemon-reload
systemctl enable local-app.service
sync
systemctl start local-app.service
