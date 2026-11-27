# Older NoCloud HTTP datasources do not fetch network-config. Apply DNS through
# networkd's cloud-init/Netplan drop-ins, retaining addresses, routes and DHCP.
import json
import pathlib
import subprocess
import sys
import urllib.request

if subprocess.run(['systemctl', 'is-active', '--quiet', 'systemd-networkd']).returncode == 0:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    network_url = __NETWORK_CONFIG__
    with opener.open(network_url, timeout=10) as response:
        primary = json.load(response)['ethernets']['primary']
    with opener.open(network_url.replace('/network-config', '/resolver-config'), timeout=10) as response:
        addresses = json.load(response)['addresses']
    saved = pathlib.Path('/var/lib/aws-emulated/resolver-addresses.json')
    previous = json.loads(saved.read_text()) if saved.exists() else []
    unit = pathlib.Path('/etc/systemd/system/aws-emulated-resolver.service')
    if addresses != previous or '--boot' in sys.argv:
        if unit.exists():
            subprocess.run(['systemctl', 'stop', 'aws-emulated-resolver.service'], check=True, timeout=10)
        for address in set(previous) - set(addresses):
            family, prefix = (['-6'], '128') if ':' in address else ([], '32')
            # Addresses disappear at reboot; deletion of an already absent alias is harmless.
            subprocess.run(['ip', *family, 'address', 'del', address + '/' + prefix, 'dev', 'lo'],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for address in addresses:
            family, prefix = (['-6'], '128') if ':' in address else ([], '32')
            subprocess.run(['ip', *family, 'address', 'replace', address + '/' + prefix, 'dev', 'lo'], check=True)
        staged = saved.with_suffix('.new')
        staged.write_text(json.dumps(addresses))
        staged.replace(saved)
    if addresses:
        subprocess.run(['systemctl', 'start', 'aws-emulated-resolver.service'], check=True, timeout=10)
    elif unit.exists():
        subprocess.run(['systemctl', 'disable', '--now', 'aws-emulated-resolver.service'], check=True, timeout=10)
    if 'nameservers' in primary:
        dns = primary['nameservers']
        # DNS directives accept unquoted DNS presentation strings. Escape a
        # literal backslash so it cannot continue the next configuration line.
        content = ('[Network]\nDNS=\nDomains=\n'
                   + 'DNS=' + ' '.join(dns['addresses']) + '\n'
                   + 'Domains=' + ' '.join(v.replace('\\', '\\092') for v in dns['search']) + '\n'
                   + '[DHCPv4]\nUseDNS=false\nUseDomains=false\n')
        pending = pathlib.Path('/run/aws-emulated-dns-pending')
        names = {p.name for root in ['/etc/systemd/network', '/run/systemd/network']
                 for pattern in ['10-cloud-init-*.network', '10-netplan-*.network']
                 for p in pathlib.Path(root).glob(pattern)}
        for name in names:
            directory = pathlib.Path('/etc/systemd/network') / (name + '.d')
            directory.mkdir(exist_ok=True)
            override = directory / '90-aws-emulated-dns.conf'
            if not override.exists() or override.read_text() != content:
                pending.touch()
                staged = override.with_name(override.name + '.new')
                staged.write_text(content)
                staged.replace(override)
        if pending.exists():
            subprocess.run(['sync'], check=True)
            # bootcmd runs before D-Bus. At runtime, resolvectl delegates managed
            # links to networkd's DNS setters. Unlike networkctl reload, these
            # preserve DHCP addresses/routes and survive lease renewals.
            if '--boot' in sys.argv:
                subprocess.run(['systemctl', 'restart', 'systemd-networkd'], check=True, timeout=20)
            else:
                for link in pathlib.Path('/sys/class/net').glob('en*'):
                    subprocess.run(['resolvectl', '--', 'dns', link.name, *(dns['addresses'] or [''])], check=True, timeout=10)
                    subprocess.run(['resolvectl', '--', 'domain', link.name, *(dns['search'] or [''])], check=True, timeout=10)
            # Keep this marker on failure so the next timer retries even when
            # the desired configuration has already been written to disk.
            pending.unlink()
