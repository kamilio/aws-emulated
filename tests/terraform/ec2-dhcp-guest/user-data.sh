#!/bin/sh
set -eu
mkdir -p /srv/app
cat /proc/sys/kernel/random/uuid > /srv/app/identity
cat > /srv/app/server.py <<'PYTHON'
import http.server,json,pathlib,socket,struct,threading,subprocess,urllib.request,urllib.error
queries=[]
def dns():
 server=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);server.bind(('127.0.0.1',53))
 while True:
  packet,peer=server.recvfrom(4096)
  try:
   pos=12;labels=[]
   while packet[pos]:
    size=packet[pos];labels.append(packet[pos+1:pos+1+size].decode());pos+=size+1
   name='.'.join(labels);queries.append(name)
   kind=struct.unpack('!H',packet[pos+1:pos+3])[0]
   address={'api.development.internal':'203.0.113.77','api.staging.internal':'203.0.113.88'}.get(name)
   answer=b''
   if address and kind==1:answer=struct.pack('!HHHIH',0xc00c,1,1,10,4)+socket.inet_aton(address)
   response=packet[:2]+struct.pack('!HHHHH',0x8180 if address else 0x8183,1,bool(answer),0,0)+packet[12:pos+5]+answer
   server.sendto(response,peer)
  except (IndexError,UnicodeError,ValueError,struct.error):pass
threading.Thread(target=dns,daemon=True).start()
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  data={'identity':pathlib.Path('/srv/app/identity').read_text(),'resolv':pathlib.Path('/etc/resolv.conf').read_text()}
  try:data['resolved']=socket.gethostbyname('api')
  except OSError as error:data['error']=str(error)
  try:
   with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://169.254.169.254/latest/meta-data/instance-id',timeout=2) as response:data['metadata_status']=response.status
  except urllib.error.HTTPError as error:data['metadata_status']=error.code
  except OSError as error:data['metadata_error']=str(error)
  data['queries']=list(queries)
  if self.path=='/debug':
   data['network']={str(p):p.read_text() for root in ['/etc/systemd/network','/run/systemd/network'] for p in pathlib.Path(root).rglob('*') if p.is_file()}
   data['cloud_log']=pathlib.Path('/var/log/cloud-init-output.log').read_text()
   data['status']=subprocess.run(['networkctl','status','--no-pager'],capture_output=True,text=True).stdout
  self.send_response(200);self.end_headers();self.wfile.write(json.dumps(data).encode())
http.server.HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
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
systemctl daemon-reload
systemctl enable local-app.service
sync
systemctl start local-app.service
