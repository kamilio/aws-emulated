import os
import socket
import socketserver
import ssl
import sqlite3
import threading
import time
from contextlib import contextmanager

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization

from test_acm import certificate, client as acm_client, material
from test_autoscaling import wait_for
from test_elbv2 import backend, client, free_port, network
from test_elbv2_tls import connect, POLICY
from test_instances import ec2_client, vm_tools
from test_launch_templates import error


@contextmanager
def echo(label=b'A', tls=None, host='127.0.0.1'):
    state = {'tls': [], 'connections': 0}
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            stream = self.request
            stream.settimeout(180)
            try:
                if tls:
                    stream = tls.wrap_socket(stream, server_side=True)
                    state['tls'].append(stream.version())
                state['connections'] += 1
                stream.sendall(label)
                while data := stream.recv(65536): stream.sendall(data)
                stream.shutdown(socket.SHUT_WR)
            except (OSError, ssl.SSLError): pass
            finally: stream.close()
    class Server(socketserver.ThreadingTCPServer):
        daemon_threads = True
        allow_reuse_address = True
        address_family = socket.AF_INET6 if ':' in host else socket.AF_INET
    server = Server((host, 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try: yield server.server_address[1], state
    finally: server.shutdown(); server.server_close(); thread.join(timeout=5)


def exact(stream, size):
    data = b''
    while len(data) < size:
        part = stream.recv(size - len(data))
        assert part, f'connection closed after {len(data)} of {size} bytes'
        data += part
    return data


def target(api, vpc, port, name='network-targets', protocol='TCP', **health):
    return api.create_target_group(Name=name, Protocol=protocol, Port=port, VpcId=vpc, TargetType='ip',
        HealthCheckIntervalSeconds=5, HealthyThresholdCount=2, UnhealthyThresholdCount=2, **health)['TargetGroups'][0]


def listener(api, lb, group, protocol='TCP', **options):
    return api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Port=free_port(), Protocol=protocol,
        DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group['TargetGroupArn']}], **options)['Listeners'][0]


def setup(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    vpc, subnets = network(ec2)
    lb = api.create_load_balancer(Name='network-balancer', Type='network', Subnets=subnets[:1])['LoadBalancers'][0]
    assert lb['Type'] == 'network' and ':loadbalancer/net/' in lb['LoadBalancerArn']
    assert lb.get('SecurityGroups', []) == []
    return process, endpoint, database, api, vpc, subnets, lb


def test_network_tcp_binary_round_robin_half_close_restart_and_drain(emulator):
    process, endpoint, database, api, vpc, subnets, lb = setup(emulator)
    with echo(b'A') as (first, _), echo(b'B') as (second, _):
        group = target(api, vpc, first); arn = group['TargetGroupArn']
        assert group['HealthCheckProtocol'] == 'TCP' and 'Matcher' not in group and 'ProtocolVersion' not in group
        api.register_targets(TargetGroupArn=arn, Targets=[{'Id': '127.0.0.1', 'Port': first}, {'Id': '127.0.0.1', 'Port': second}])
        entry = listener(api, lb, group); address = (lb['DNSName'], entry['Port'])
        wait_for(lambda: api.describe_target_health(TargetGroupArn=arn)['TargetHealthDescriptions'],
                 lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
        labels = set()
        payload = bytes(range(256)) * 4096
        for _ in range(4):
            with socket.create_connection(address, timeout=10) as stream:
                labels.add(exact(stream, 1))
                # Concurrent reads/writes exercise backpressure in both directions.
                thread = threading.Thread(target=lambda: (stream.sendall(payload), stream.shutdown(socket.SHUT_WR)))
                thread.start(); assert exact(stream, len(payload)) == payload; thread.join(timeout=10)
                assert not thread.is_alive() and stream.recv(1) == b''
        assert labels == {b'A', b'B'}
        process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY'))
        assert api.describe_load_balancers(LoadBalancerArns=[lb['LoadBalancerArn']])['LoadBalancers'][0]['DNSName'] == address[0]
        with socket.create_connection(address, timeout=5) as stream:
            label = exact(stream, 1); selected = first if label == b'A' else second
            api.modify_target_group_attributes(TargetGroupArn=arn, Attributes=[{'Key': 'deregistration_delay.timeout_seconds', 'Value': '1'}])
            api.deregister_targets(TargetGroupArn=arn, Targets=[{'Id': '127.0.0.1', 'Port': selected}])
            time.sleep(1.3)
            stream.sendall(b'old connection'); assert exact(stream, 14) == b'old connection'
            with socket.create_connection(address, timeout=5) as new:
                assert exact(new, 1) != label
            api.modify_target_group_attributes(TargetGroupArn=arn, Attributes=[{'Key': 'deregistration_delay.connection_termination.enabled', 'Value': 'true'}])
            assert stream.recv(1) == b''
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']); api.delete_target_group(TargetGroupArn=arn)
        ec2 = ec2_client(endpoint)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM elbv2_resources').fetchone()[0] == 0


def test_network_tls_frontend_backend_alpn_certificates_and_protocol_changes(emulator, tmp_path):
    process, endpoint, _, api, vpc, _, lb = setup(emulator)
    acm = acm_client(endpoint)
    root = certificate('network root', ca=True)
    pair = certificate(issuer=root); arn = acm.import_certificate(**material(pair, [root]))['CertificateArn']
    # The backend certificate is unrelated and self-signed, matching NLB's encrypted target behavior.
    backend_cert = material(certificate('backend.local'))
    cert_file, key_file = tmp_path / 'backend.pem', tmp_path / 'backend.key'
    cert_file.write_bytes(backend_cert['Certificate']); key_file.write_bytes(backend_cert['PrivateKey'])
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); tls.load_cert_chain(cert_file, key_file)
    with echo(b'T', tls=tls) as (port, state), echo(b'P') as (plain, _):
        group = target(api, vpc, port, protocol='TLS'); target_arn = group['TargetGroupArn']
        api.register_targets(TargetGroupArn=target_arn, Targets=[{'Id': '127.0.0.1'}])
        error('ValidationError', api.create_listener, LoadBalancerArn=lb['LoadBalancerArn'], Port=free_port(), Protocol='TCP', DefaultActions=[{'Type':'forward','TargetGroupArn':target_arn}])
        entry = listener(api, lb, group, 'TLS', Certificates=[{'CertificateArn': arn}], SslPolicy=POLICY, AlpnPolicy=['HTTP2Preferred'])
        def check(label, alpn):
            with connect(lb['DNSName'], entry['Port'], root, alpn=('http/1.1', 'h2')) as stream:
                assert stream.selected_alpn_protocol() == alpn and exact(stream, 1) == label
                payload = b'\x00TLS binary\xff' * 2048
                stream.sendall(payload); assert exact(stream, len(payload)) == payload
        check(b'T', 'h2'); assert state['tls']
        tunnel = target(api, vpc, port, name='tls-passthrough')
        api.register_targets(TargetGroupArn=tunnel['TargetGroupArn'], Targets=[{'Id':'127.0.0.1'}])
        passthrough = listener(api, lb, tunnel)
        trust = ssl.create_default_context(cadata=backend_cert['Certificate'].decode())
        with socket.create_connection((lb['DNSName'], passthrough['Port']), timeout=5) as raw:
            with trust.wrap_socket(raw, server_hostname='backend.local') as stream:
                assert exact(stream, 1) == b'T'; stream.sendall(b'end to end'); assert exact(stream, 10) == b'end to end'

        error('ResourceInUseException', acm.delete_certificate, CertificateArn=arn)
        plain_group = target(api, vpc, plain, name='plain-targets')
        api.register_targets(TargetGroupArn=plain_group['TargetGroupArn'], Targets=[{'Id':'127.0.0.1'}])
        api.modify_listener(ListenerArn=entry['ListenerArn'], AlpnPolicy=['HTTP1Only'], DefaultActions=[{'Type':'forward','TargetGroupArn':plain_group['TargetGroupArn']}])
        check(b'P', 'http/1.1')
        process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY'))
        check(b'P', 'http/1.1')
        api.modify_listener(ListenerArn=entry['ListenerArn'], Protocol='TCP')
        updated = api.describe_listeners(ListenerArns=[entry['ListenerArn']])['Listeners'][0]
        assert 'AlpnPolicy' not in updated and 'Certificates' not in updated and 'SslPolicy' not in updated
        with socket.create_connection((lb['DNSName'], entry['Port']), timeout=5) as stream:
            assert exact(stream, 1) == b'P'; stream.sendall(b'plain'); assert exact(stream, 5) == b'plain'
        acm.delete_certificate(CertificateArn=arn)
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        for group in [group, plain_group, tunnel]: api.delete_target_group(TargetGroupArn=group['TargetGroupArn'])


def test_network_http_health_checks_and_invalid_requests_preserve_state(emulator):
    _, endpoint, database, api, vpc, _, lb = setup(emulator)
    with echo() as (port, _), backend('health') as (health_port, state):
        group = target(api, vpc, port, HealthCheckProtocol='HTTP', HealthCheckPort=str(health_port), HealthCheckPath='/health')
        arn = group['TargetGroupArn']; api.register_targets(TargetGroupArn=arn, Targets=[{'Id':'127.0.0.1'}])
        entry = listener(api, lb, group)
        health = lambda: api.describe_target_health(TargetGroupArn=arn)['TargetHealthDescriptions'][0]['TargetHealth']['State']
        wait_for(health, lambda state: state == 'healthy')
        state['healthy'] = False; wait_for(health, lambda state: state == 'unhealthy', timeout=20)
        api.modify_target_group(TargetGroupArn=arn, Matcher={'HttpCode':'500-599'})
        wait_for(health, lambda state: state == 'healthy', timeout=20)
        api.modify_target_group(TargetGroupArn=arn, HealthCheckProtocol='TCP', HealthCheckPort='traffic-port')
        updated = api.describe_target_groups(TargetGroupArns=[arn])['TargetGroups'][0]
        assert 'HealthCheckPath' not in updated and 'Matcher' not in updated
        sg = ec2_client(endpoint).describe_security_groups(Filters=[{'Name':'vpc-id','Values':[vpc]}])['SecurityGroups'][0]['GroupId']
        error('InvalidConfigurationRequest', api.set_security_groups, LoadBalancerArn=lb['LoadBalancerArn'], SecurityGroups=[sg])
        original = api.describe_listeners(ListenerArns=[entry['ListenerArn']])['Listeners'][0]
        for changes in [{'Protocol':'HTTP'}, {'AlpnPolicy':['HTTP1Only']}, {'DefaultActions':[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200'}}]}]:
            with pytest.raises(ClientError): api.modify_listener(ListenerArn=entry['ListenerArn'], **changes)
            assert api.describe_listeners(ListenerArns=[entry['ListenerArn']])['Listeners'][0] == original
        error('ValidationError', api.create_rule, ListenerArn=entry['ListenerArn'], Priority=1,
            Conditions=[{'Field':'path-pattern','Values':['/*']}], Actions=[{'Type':'forward','TargetGroupArn':arn}])
        error('ValidationError', api.describe_rules, ListenerArn=entry['ListenerArn'])
        replacement = free_port()
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER network_listener_failure BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='listener' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalError', api.modify_listener, ListenerArn=entry['ListenerArn'], Port=replacement)
        with socket.socket() as available: available.bind((lb['DNSName'], replacement))
        with socket.create_connection((lb['DNSName'], entry['Port']), timeout=5) as stream:
            assert exact(stream, 1) == b'A'
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER network_listener_failure')
        assert client(endpoint, region='eu-west-1').describe_load_balancers()['LoadBalancers'] == []
        error('LoadBalancerNotFound', client(endpoint, key='123456789012').describe_load_balancers, LoadBalancerArns=[lb['LoadBalancerArn']])
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']); api.delete_target_group(TargetGroupArn=arn)


def test_network_private_ec2_instance_target_and_recovery(emulator, vm_tools):
    from pathlib import Path
    import requests
    from test_instances import AMI
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    process, endpoint, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api, ec2 = client(endpoint), ec2_client(endpoint)
    vpc, subnets = network(ec2)
    instance = ec2.run_instances(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnets[0],
        UserData=Path('tests/terraform/instance/user-data.sh').read_text().replace('echo AWS_MOCK_USER_DATA_COMPLETED', 'sync\necho AWS_MOCK_USER_DATA_COMPLETED'))['Instances'][0]
    assert 'PublicIpAddress' not in instance
    lb = api.create_load_balancer(Name='private-network', Type='network', Subnets=subnets[:1])['LoadBalancers'][0]
    group = api.create_target_group(Name='private-network', Protocol='TCP', Port=8080, VpcId=vpc, TargetType='instance',
        HealthCheckIntervalSeconds=5, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]
    api.register_targets(TargetGroupArn=group['TargetGroupArn'], Targets=[{'Id': instance['InstanceId']}])
    entry = listener(api, lb, group)
    closed_group = api.create_target_group(Name='private-closed', Protocol='TCP', Port=65000, VpcId=vpc, TargetType='instance',
        HealthCheckIntervalSeconds=5, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]
    api.register_targets(TargetGroupArn=closed_group['TargetGroupArn'], Targets=[{'Id': instance['InstanceId']}])
    listener(api, lb, closed_group)
    session = requests.Session(); session.trust_env = False
    def application():
        try: return session.get(f'http://{lb["DNSName"]}:{entry["Port"]}', timeout=3).text
        except requests.RequestException: return ''
    try:
        wait_for(application, lambda body: 'Terraform launched a real Linux application' in body, timeout=150)
        wait_for(lambda: api.describe_target_health(TargetGroupArn=closed_group['TargetGroupArn'])['TargetHealthDescriptions'][0]['TargetHealth']['State'], lambda state: state == 'unhealthy', timeout=15)
        wait_for(lambda: ec2.get_console_output(InstanceId=instance['InstanceId']).get('Output', ''), lambda output: 'AWS_MOCK_USER_DATA_COMPLETED' in output)
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        wait_for(application, lambda body: 'Terraform launched a real Linux application' in body, timeout=150)
    finally:
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        api.delete_target_group(TargetGroupArn=group['TargetGroupArn'])
        api.delete_target_group(TargetGroupArn=closed_group['TargetGroupArn'])
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


def test_network_tcp_idle_timeout_tracks_activity_in_either_direction(emulator):
    _, _, _, api, vpc, _, lb = setup(emulator)
    with echo() as (port, _):
        group = target(api, vpc, port)
        api.register_targets(TargetGroupArn=group['TargetGroupArn'], Targets=[{'Id':'127.0.0.1'}])
        entry = listener(api, lb, group)
        api.modify_listener_attributes(ListenerArn=entry['ListenerArn'], Attributes=[{'Key':'tcp.idle_timeout.seconds','Value':'60'}])
        with socket.create_connection((lb['DNSName'], entry['Port']), timeout=5) as idle, socket.create_connection((lb['DNSName'], entry['Port']), timeout=5) as active:
            assert exact(idle, 1) == exact(active, 1) == b'A'
            time.sleep(35)
            active.sendall(b'keep alive'); assert exact(active, 10) == b'keep alive'
            time.sleep(28)
            assert idle.recv(1) == b''
            active.sendall(b'still alive'); assert exact(active, 11) == b'still alive'
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']); api.delete_target_group(TargetGroupArn=group['TargetGroupArn'])
