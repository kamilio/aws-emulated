"""NLB canary weights select new TCP/TLS connections without moving live streams."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import socket
import ssl

import pytest

from test_acm import certificate, client as acm_client, material
from test_elbv2 import free_port
from test_elbv2_network import setup, echo, exact, target
from test_elbv2_tls import connect, POLICY
from test_elbv2_weighted import action
from test_launch_templates import error


@pytest.mark.parametrize('protocol,backend_protocol', [('TCP', 'TCP'), ('TLS', 'TCP'), ('TLS', 'TLS')])
def test_weighted_connections_shifts_empty_groups_restart_and_tls(emulator, tmp_path, protocol, backend_protocol):
    process, endpoint, _, api, vpc, _, lb = setup(emulator)
    root = certificate('weighted network root', ca=True)
    options = {}
    if protocol == 'TLS':
        arn = acm_client(endpoint).import_certificate(**material(certificate(issuer=root), [root]))['CertificateArn']
        options = dict(Certificates=[{'CertificateArn': arn}], SslPolicy=POLICY)
    backend_tls = None
    if backend_protocol == 'TLS':
        pair = material(certificate('weighted-backend.local'))
        cert_file, key_file = tmp_path / 'backend.pem', tmp_path / 'backend.key'
        cert_file.write_bytes(pair['Certificate']); key_file.write_bytes(pair['PrivateKey'])
        backend_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); backend_tls.load_cert_chain(cert_file, key_file)
    with echo(b'A', tls=backend_tls) as (first, _), echo(b'B', tls=backend_tls) as (second, _):
        groups = [target(api, vpc, port, name='weighted-'+name, protocol=backend_protocol)['TargetGroupArn']
                  for name, port in [('first', first), ('second', second), ('empty', first)]]
        for group in groups[:2]:
            api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1'}])
        entry = api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Port=free_port(), Protocol=protocol,
            DefaultActions=action(groups, [1, 3, 0]), **options)['Listeners'][0]
        def open_connection():
            if protocol == 'TLS': return connect(lb['DNSName'], entry['Port'], root)
            return socket.create_connection((lb['DNSName'], entry['Port']), timeout=5)
        def sample(_):
            with open_connection() as stream:
                label = exact(stream, 1)
                payload = b'\x00weighted\xff' * 1024
                stream.sendall(payload); assert exact(stream, len(payload)) == payload
                return label
        with ThreadPoolExecutor(max_workers=12) as workers:
            counts = Counter(workers.map(sample, range(240)))
        assert 25 < counts[b'A'] < 100 and sum(counts.values()) == 240, counts
        for group in groups:
            assert api.describe_target_groups(TargetGroupArns=[group])['TargetGroups'][0]['LoadBalancerArns'] == [lb['LoadBalancerArn']]
            error('ResourceInUse', api.delete_target_group, TargetGroupArn=group)
        with open_connection() as existing:
            previous = exact(existing, 1)
            next_label = b'B' if previous == b'A' else b'A'
            weights = [0, 999, 0] if previous == b'A' else [999, 0, 0]
            api.modify_listener(ListenerArn=entry['ListenerArn'], DefaultActions=action(groups, weights))
            assert {sample(None) for _ in range(12)} == {next_label}
            existing.sendall(b'existing connection'); assert exact(existing, 19) == b'existing connection'
        # Neither empty groups nor a zero total silently spill traffic to another group.
        for weights in ([0, 0, 1], [0, 0, 0]):
            api.modify_listener(ListenerArn=entry['ListenerArn'], DefaultActions=action(groups, weights))
            with open_connection() as stream:
                try: assert stream.recv(1) == b''
                except (ConnectionResetError, ssl.SSLError): pass
        api.modify_listener(ListenerArn=entry['ListenerArn'], DefaultActions=action(groups, [0, 1, 0]))
        process.kill(); process.wait(timeout=15); emulator()
        assert {sample(None) for _ in range(12)} == {b'B'}
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        for group in groups: api.delete_target_group(TargetGroupArn=group)


def test_weighted_network_protocol_validation_is_atomic(emulator):
    _, endpoint, _, api, vpc, _, lb = setup(emulator)
    root = certificate('weighted root', ca=True)
    cert = acm_client(endpoint).import_certificate(**material(certificate(issuer=root), [root]))['CertificateArn']
    groups = [target(api, vpc, 8080, name='protocol-'+protocol, protocol=protocol)['TargetGroupArn'] for protocol in ['TCP', 'TLS']]
    entry = api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Port=free_port(), Protocol='TLS',
        Certificates=[{'CertificateArn': cert}], SslPolicy=POLICY, DefaultActions=action(groups[:1], [1]))['Listeners'][0]
    for weights in ([1, 1], [1, 0]):
        error('ValidationError', api.modify_listener, ListenerArn=entry['ListenerArn'], DefaultActions=action(groups, weights))
        assert api.describe_listeners(ListenerArns=[entry['ListenerArn']])['Listeners'] == [entry]
    api.modify_listener(ListenerArn=entry['ListenerArn'], DefaultActions=action(groups[1:], [1]))
    error('ValidationError', api.modify_listener, ListenerArn=entry['ListenerArn'], Protocol='TCP')
    assert api.describe_listeners(ListenerArns=[entry['ListenerArn']])['Listeners'][0]['Protocol'] == 'TLS'
    api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    for group in groups: api.delete_target_group(TargetGroupArn=group)
