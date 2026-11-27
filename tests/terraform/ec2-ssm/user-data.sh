#!/bin/sh
set -eu
mkdir -p /srv/app
printf 'Terraform launched a real Linux application\n' > /srv/app/index.html
python3 - <<'METADATA'
import urllib.request
request=urllib.request.Request('http://169.254.169.254/latest/api/token',method='PUT',headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'})
token=urllib.request.urlopen(request,timeout=5).read().decode()
request=urllib.request.Request('http://169.254.169.254/latest/dynamic/instance-identity/document',headers={'X-aws-ec2-metadata-token':token})
with open('/srv/app/identity.json','wb') as output:output.write(urllib.request.urlopen(request,timeout=5).read())
METADATA
cat /proc/sys/kernel/random/uuid >> /srv/app/index.html
cp /etc/os-release /srv/app/os-release
cat > /etc/systemd/system/local-app.service <<'UNIT'
[Unit]
After=network.target
[Service]
ExecStart=/usr/bin/python3 -m http.server 8080 --bind 0.0.0.0 --directory /srv/app
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable local-app.service
sync
systemctl start local-app.service
echo AWS_MOCK_USER_DATA_COMPLETED > /dev/ttyS0
