#!/bin/sh
set -eu
mkdir -p /srv/app
cat /proc/sys/kernel/random/uuid > /srv/app/identity
cat > /srv/app/server.py <<'PY'
import hashlib,http.client,http.server,json,pathlib,socket,struct,subprocess,threading,urllib.parse,urllib.request
identity=pathlib.Path('/srv/app/identity').read_text().strip()
payload=bytes(range(256))*234
blob=bytes(range(256))*4096
connections={}
datagrams={}
connection_lock=threading.Lock()
def udp(family):
 with socket.socket(family,socket.SOCK_DGRAM) as server:
  if family==socket.AF_INET6:server.setsockopt(socket.IPPROTO_IPV6,socket.IPV6_V6ONLY,1)
  server.bind(('::' if family==socket.AF_INET6 else '0.0.0.0',8081))
  while True:
   data,peer=server.recvfrom(65535)
   server.sendto(identity.encode()+b'|'+peer[0].encode()+b'|'+data,peer)
for family in [socket.AF_INET,socket.AF_INET6]:threading.Thread(target=udp,args=(family,),daemon=True).start()
def checksum(packet):
 if len(packet)%2:packet+=b'\0'
 value=sum(struct.unpack('!'+str(len(packet)//2)+'H',packet))
 while value>>16:value=(value&65535)+(value>>16)
 return ~value&65535
class Handler(http.server.BaseHTTPRequestHandler):
 protocol_version='HTTP/1.1'
 def log_message(self,*args):pass
 def do_GET(self):
  query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
  data={'identity':identity,'peer':self.client_address[0],'local':self.connection.getsockname()[0]}
  if self.path.startswith('/addresses'):
   opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
   def metadata(path):
    with opener.open('http://169.254.169.254/latest/meta-data/'+path,timeout=3) as response:return response.read().decode()
   mac=metadata('mac');prefix='network/interfaces/macs/'+mac+'/'
   data.update(primary=metadata('local-ipv4'),assigned=metadata(prefix+'local-ipv4s').splitlines(),interface=metadata(prefix+'interface-id'))
   try:public=metadata(prefix+'public-ipv4s').splitlines()
   except urllib.error.HTTPError as error:
    if error.code!=404:raise
    public=[]
   data['public']={address:metadata(prefix+'ipv4-associations/'+address) for address in public}
   try:data['ipv6']=metadata(prefix+'ipv6s').splitlines()
   except urllib.error.HTTPError as error:
    if error.code!=404:raise
    data['ipv6']=[]
   device=next(n['ifname'] for n in json.loads(subprocess.check_output(['ip','-j','address'])) if n.get('address')==mac)
   for address in data['assigned'] if 'sync' in query else query.get('add',[]):
    if address!=data['primary']:subprocess.check_call(['ip','address','replace',address+'/32','dev',device])
   data['configured']=json.loads(subprocess.check_output(['ip','-j','address','show','dev',device]))[0]['addr_info']
  elif self.path.startswith('/stream'):
   with connection_lock:
    name=query.get('name',['default'])[0]
    if 'close' in query:
     connection=connections.pop(name,None)
     if connection:connection.close()
     data['closed']=True
    else:
     try:
      connection=connections.get(name)
      if connection is None:
       connection=http.client.HTTPConnection(query['ip'][0],int(query.get('port',['8080'])[0]),timeout=3,source_address=(query['source'][0],0) if 'source' in query else None)
       connections[name]=connection
      connection.request('GET','/identity');remote=json.loads(connection.getresponse().read())
      data.update(remote=remote['identity'],source=remote['peer'],port=connection.sock.getsockname()[1])
     except (OSError,http.client.HTTPException) as error:
      data['error']=str(error)
      connection=connections.pop(name,None)
      if connection:connection.close()
  elif self.path.startswith('/datagram'):
   with connection_lock:
    name=query.get('name',['default'])[0]
    try:
     stream=datagrams.get(name)
     if stream is None:
      stream=socket.socket(socket.AF_INET6 if ":" in query["ip"][0] else socket.AF_INET,socket.SOCK_DGRAM);stream.settimeout(3)
      if 'source' in query:stream.bind((query['source'][0],0))
      datagrams[name]=stream
     stream.sendto(b'tracking',(query['ip'][0],int(query.get('port',['8081'])[0])));reply,peer=stream.recvfrom(65535)
     remote,address,echo=reply.split(b'|',2)
     data.update(remote=remote.decode(),source=address.decode(),correct=echo==b'tracking',port=stream.getsockname()[1])
    except OSError as error:data['error']=str(error)
  elif self.path.startswith('/probe'):
   try:
    target=query['ip'][0];transport=query.get('transport',['tcp'])[0];v6=':' in target
    if transport=='udp':
     with socket.socket(socket.AF_INET6 if v6 else socket.AF_INET,socket.SOCK_DGRAM) as stream:
      stream.settimeout(3)
      if 'source' in query:stream.bind((query['source'][0],0))
      stream.sendto(payload,(target,int(query.get('port',['8081'])[0])));reply,peer=stream.recvfrom(65535)
     remote,address,echo=reply.split(b'|',2)
     data.update(remote=remote.decode(),source=address.decode(),received=len(echo),correct=echo==payload,peer=peer[0])
    elif transport=='icmp':
     with socket.socket(socket.AF_INET6 if v6 else socket.AF_INET,socket.SOCK_RAW,socket.IPPROTO_ICMPV6 if v6 else socket.IPPROTO_ICMP) as stream:
      stream.settimeout(3)
      if 'source' in query:stream.bind((query['source'][0],0))
      packet=struct.pack('!BBHHH',128 if v6 else 8,0,0,int(query.get('icmp_id',['1974'])[0]),1)+payload[:32]
      if not v6:packet=packet[:2]+struct.pack('!H',checksum(packet))+packet[4:]
      stream.sendto(packet,(target,0));reply,peer=stream.recvfrom(65535)
     offset=0 if v6 else (reply[0]&15)*4
     data.update(correct=reply[offset:offset+2]==(b'\x81\0' if v6 else b'\0\0') and reply[offset+4:]==packet[4:],peer=peer[0])
    else:
     connection=http.client.HTTPConnection(target,int(query.get('port',['8080'])[0]),timeout=3,source_address=(query['source'][0],0) if 'source' in query else None)
     try:
      connection.request('GET','/identity');remote=json.loads(connection.getresponse().read())
      connection.request('GET','/blob');body=connection.getresponse().read()
      data.update(remote=remote['identity'],source=remote['peer'],received=len(body),correct=body==blob,destination=remote['local'])
     finally:connection.close()
   except OSError as error:data['error']=str(error)
  elif self.path.startswith('/fetch'):
   try:
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(query['url'][0],timeout=10) as response:data['response']=json.loads(response.read())
   except OSError as error:data['error']=str(error)
  elif self.path.startswith('/external'):
   try:data['addresses']=sorted({v[4][0] for v in socket.getaddrinfo('example.com',443)})
   except OSError as error:data['error']=str(error)
  elif self.path.startswith('/metadata'):
   try:
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open('http://169.254.169.254/latest/meta-data/instance-id',timeout=3) as response:data['instance_id']=response.read().decode()
   except OSError as error:data['error']=str(error)
  body=blob if self.path.startswith('/blob') else json.dumps(data).encode()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
class V6Server(http.server.ThreadingHTTPServer):
 address_family=socket.AF_INET6
 def server_bind(self):
  self.socket.setsockopt(socket.IPPROTO_IPV6,socket.IPV6_V6ONLY,1)
  super().server_bind()
threading.Thread(target=V6Server(('::',8080),Handler).serve_forever,daemon=True).start()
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
