from pathlib import Path

from websockets.exceptions import ConnectionClosed, InvalidStatus

from test_autoscaling import wait_for
from test_elbv2 import client, network, free_port
from test_elbv2_websocket import ws
from test_instances import AMI, ec2_client, vm_tools


def test_websocket_private_instance_and_ip_targets_survive_emulator_restart(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    ec2 = ec2_client(endpoint); api = client(endpoint); vpc, subnets = network(ec2)
    script = Path('tests/terraform/instance/user-data.sh').read_text()
    script = script.replace('mkdir -p /srv/app', 'mkdir -p /srv/app\ncat /proc/sys/kernel/random/uuid > /srv/app/boot-id')
    script = script.replace('cat > /etc/systemd', "cat > /srv/app/ws_app.py <<'PYAPP'\n" + Path('tests/fixtures/elbv2-websocket.py').read_text() + 'PYAPP\ncat > /etc/systemd')
    script = script.replace('-m http.server 8080 --bind 0.0.0.0 --directory /srv/app', '/srv/app/ws_app.py')
    instance = ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnets[0], UserData=script)['Instances'][0]
    iid = instance['InstanceId']; assert 'PublicIpAddress' not in instance
    lb = api.create_load_balancer(Name='guest-websocket', Subnets=subnets)['LoadBalancers'][0]; groups = []
    try:
        for kind, target in [('instance', iid), ('ip', instance['PrivateIpAddress'])]:
            group = api.create_target_group(Name='guest-ws-' + kind, Protocol='HTTP', Port=8080, VpcId=vpc, TargetType=kind, HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']; groups.append(group)
            api.register_targets(TargetGroupArn=group, Targets=[{'Id': target}])
        port = free_port(); listener = api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=port, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': groups[0]}])['Listeners'][0]
        api.create_rule(ListenerArn=listener['ListenerArn'], Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/ip']}], Actions=[{'Type': 'forward', 'TargetGroupArn': groups[1]}])
        for group in groups:
            wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda rows: rows and rows[0]['TargetHealth']['State'] == 'healthy', timeout=150)
        boot = None
        for restart in [False, True]:
            if restart:
                process.kill(); process.wait(timeout=10); emulator()
                def ready():
                    try:
                        with ws(f'http://{lb["DNSName"]}:{port}', '/instance') as connection: return connection.recv(timeout=5)
                    except (ConnectionClosed, InvalidStatus, OSError, TimeoutError): return None
                wait_for(ready, lambda identity: identity == boot, timeout=150)
            for path in ['/instance', '/ip']:
                with ws(f'http://{lb["DNSName"]}:{port}', path) as connection:
                    identity = connection.recv(timeout=5); assert len(identity) == 36
                    if boot is None: boot = identity
                    assert identity == boot
                    for message in ['real guest', b'\x00\xff' * 65536]:
                        connection.send(message); assert connection.recv(timeout=5) == message
                    assert connection.ping().wait(2)
        assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    finally:
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        for group in groups: api.delete_target_group(TargetGroupArn=group)
        ec2.terminate_instances(InstanceIds=[iid])
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
