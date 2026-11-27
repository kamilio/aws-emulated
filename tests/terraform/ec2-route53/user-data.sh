#!/bin/sh
set -eu
mkdir -p /srv/app
cat /proc/sys/kernel/random/uuid > /srv/app/identity
cat > /srv/app/server.py <<'PY'
import base64,http.server,json,os,pathlib,socket,struct,threading,time,urllib.request,urllib.error
from urllib.parse import urlsplit,parse_qs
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
  time.sleep(.02)
threading.Thread(target=metadata_probe,daemon=True).start()
def identity():
 return {'identity':pathlib.Path('/srv/app/identity').read_text(),'boot_id':pathlib.Path('/proc/sys/kernel/random/boot_id').read_text(),'pid':os.getpid(),'metadata_checks':dict(checks)}
def read_exact(stream,n):
 data=b''
 while len(data)<n:
  part=stream.recv(n-len(data))
  if not part:raise EOFError()
  data+=part
 return data
class Handler(http.server.BaseHTTPRequestHandler):
 protocol_version='HTTP/1.1'
 def log_message(self,*args):pass
 def reply(self,data,status=200):
  body=json.dumps(data).encode();self.send_response(status);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
 def do_GET(self):
  query=parse_qs(urlsplit(self.path).query);data=identity()
  if self.path.startswith('/lookup'):
   try:
    name=query['name'][0]
    data['addresses']=sorted({a[4][0] for a in socket.getaddrinfo(name,8080,socket.AF_INET,socket.SOCK_STREAM)})
    if query.get('fetch')==['true']:
     with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://'+name+':8080/identity',timeout=5) as response:data['application']=json.load(response)
   except OSError as error:data['error']=str(error)
  elif self.path.startswith('/debug'):
   import subprocess
   data['journal']=subprocess.run(['journalctl','-u','aws-emulated-resolver.service','-u','aws-emulated-dns.service','--no-pager'],text=True,capture_output=True).stdout
  data['resolv']=pathlib.Path('/etc/resolv.conf').read_text()
  self.reply(data)
 def do_POST(self):
  try:
   data=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
   tcp=data.get('tcp',False);packet=base64.b64decode(data['packet'])
   server=data.get('server','169.254.169.253')
   with socket.socket(socket.AF_INET6 if ':' in server else socket.AF_INET,socket.SOCK_STREAM if tcp else socket.SOCK_DGRAM) as stream:
    stream.settimeout(12);stream.connect((server,53))
    if tcp:
     stream.sendall(struct.pack('!H',len(packet))+packet);reply=read_exact(stream,struct.unpack('!H',read_exact(stream,2))[0])
    else:stream.send(packet);reply=stream.recv(65535)
   self.reply({'packet':base64.b64encode(reply).decode()})
  except Exception as error:self.reply({'error':str(error)},500)
http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()
PY
cat > /etc/systemd/system/app.service <<'UNIT'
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
systemctl enable app.service
sync
systemctl start app.service
