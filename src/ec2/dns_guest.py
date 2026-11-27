# Older NoCloud HTTP datasources do not fetch network-config. Apply DNS through
# networkd's cloud-init/Netplan drop-ins, retaining addresses, routes and DHCP.
import json
import pathlib
import subprocess
import urllib.request

if subprocess.run(['systemctl', 'is-active', '--quiet', 'systemd-networkd']).returncode == 0:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(__NETWORK_CONFIG__, timeout=10) as response:
        primary = json.load(response)['ethernets']['primary']
    if 'nameservers' in primary:
        dns = primary['nameservers']
        # DNS directives accept unquoted DNS presentation strings. Escape a
        # literal backslash so it cannot continue the next configuration line.
        content = ('[Network]\nDNS=\nDomains=\n'
                   + 'DNS=' + ' '.join(dns['addresses']) + '\n'
                   + 'Domains=' + ' '.join(v.replace('\\', '\\092') for v in dns['search']) + '\n'
                   + '[DHCPv4]\nUseDNS=false\nUseDomains=false\n')
        changed = False
        names = {p.name for root in ['/etc/systemd/network', '/run/systemd/network']
                 for pattern in ['10-cloud-init-*.network', '10-netplan-*.network']
                 for p in pathlib.Path(root).glob(pattern)}
        for name in names:
            directory = pathlib.Path('/etc/systemd/network') / (name + '.d')
            directory.mkdir(exist_ok=True)
            override = directory / '90-aws-emulated-dns.conf'
            if not override.exists() or override.read_text() != content:
                override.write_text(content)
                changed = True
        if changed:
            subprocess.run(['sync'], check=True)
            # bootcmd runs before D-Bus, so networkctl cannot reload yet.
            subprocess.run(['systemctl', 'restart', 'systemd-networkd'], check=True)
