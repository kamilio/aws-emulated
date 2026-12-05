#!/bin/sh
set -eu
mkdir -p /srv/app
printf 'Terraform launched a real Linux application\n' > /srv/app/index.html
cat /proc/sys/kernel/random/uuid >> /srv/app/index.html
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
# The native tests cut power after HTTP becomes reachable. Flush setup first.
sync
systemctl start local-app.service
echo AWS_MOCK_USER_DATA_COMPLETED > /dev/ttyS0
