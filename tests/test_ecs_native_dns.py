"""Private DNS and Resolver forwarding from native ECS without a host Docker daemon."""
import json
import os
import sqlite3
import subprocess

import dns.rcode
import pytest

from test_discovered_logs import services
from test_ecs_native import native, client, until
from test_ecs_native_network import podman
from test_ecs_network import configuration
import test_ecs_discovered_dns as queries
from test_route53 import change, record
from test_route53_dns import values
from test_route53resolver_dns import authority, rule

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires the native ECS VM runtime')


def test_native_private_dns_scope_forwarding_outages_restart_and_cleanup(native, services, authority, monkeypatch):
    process, endpoint, _, root, start = native
    process.kill(); process.wait(timeout=15)
    process, _ = start(True, '--dns-bind', '127.0.0.1:0')
    peers = {name: services(name) for name in ['ec2', 'route53', 'route53resolver']}
    ecs, ec2, r53, resolver = (client(address, name) for address, name in [(endpoint, 'ecs'), (peers['ec2'][1], 'ec2'), (peers['route53'][1], 'route53'), (peers['route53resolver'][1], 'route53resolver')])
    monkeypatch.setattr(queries, 'docker', lambda *args: podman(root, *args))
    ecs.create_cluster(clusterName='app')
    ecs.register_task_definition(family='dns', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[{'name': 'app', 'image': 'docker.io/library/python:3.11-alpine', 'entryPoint': ['python3', '-u', '-c'], 'command': ['import time;print("native-dns-ready",flush=True);time.sleep(3600)'], 'memory': 128, 'stopTimeout': 2}])
    networks, tasks = [], []

    def state(arn, status='RUNNING'):
        value = ecs.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        if status == 'RUNNING':
            assert value['lastStatus'] != 'STOPPED', value.get('stoppedReason')
        return value if value['lastStatus'] == status else None

    def query(task, name, *, tcp=False, code=dns.rcode.NOERROR, expected=None):
        def ready():
            try:
                response = queries.task_query(task, name, tcp=tcp)
                return response if response.rcode() == code and (expected is None or values(response) == expected) else None
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                return None
        return until(ready, 60)

    for index in range(2):
        vpc = ec2.create_vpc(CidrBlock=f'10.{230 + index}.0.0/16')['Vpc']['VpcId']
        subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.{230 + index}.1.0/24')['Subnet']['SubnetId']
        group = ec2.create_security_group(VpcId=vpc, GroupName='dns', Description='native DNS')['GroupId']
        zone = r53.create_hosted_zone(Name='native.private.test', CallerReference=str(index), VPC={'VPCId': vpc, 'VPCRegion': 'us-east-1'})['HostedZone']['Id']
        change(r53, zone, ('CREATE', record('app.native.private.test', values=(f'192.0.2.{10 + index}',), ttl=0)))
        networks.append((vpc, subnet, group, zone))
        arn = ecs.run_task(cluster='app', taskDefinition='dns', launchType='FARGATE', networkConfiguration=configuration(subnet, group))['tasks'][0]['taskArn']
        if index == 0:
            install = root / 'dns-install.log'
            until(lambda: install.exists() and 'STEP 1/3' in install.read_text(), 900)
            process.kill(); process.wait(timeout=15)
            process, restored = start(True, '--dns-bind', '127.0.0.1:0')
            assert restored == endpoint
        task = until(lambda: state(arn), 900)
        for tcp in [False, True]:
            query(task, 'app.native.private.test', tcp=tcp, expected={f'192.0.2.{10 + index}'})
            query(task, 'absent.native.private.test', tcp=tcp, code=dns.rcode.NXDOMAIN)
        tasks.append(task)

    # The operating-system resolver uses the same scoped path; public names still resolve.
    for index, task in enumerate(tasks):
        cid = task['containers'][0]['runtimeId']
        code = "import socket;print(socket.gethostbyname('app.native.private.test'));print(socket.gethostbyname('example.com'))"
        answers = podman(root, 'exec', cid, 'python3', '-c', code).splitlines()
        assert answers[0] == f'192.0.2.{10 + index}' and len(answers) == 2
    first_vpc, _, _, first_zone = networks[0]
    change(r53, first_zone, ('UPSERT', record('app.native.private.test', values=('192.0.2.30',), ttl=0)))
    query(tasks[0], 'app.native.private.test', expected={'192.0.2.30'})
    query(tasks[1], 'app.native.private.test', expected={'192.0.2.11'})
    added = r53.create_hosted_zone(Name='added.private.test', CallerReference='added', VPC={'VPCId': first_vpc, 'VPCRegion': 'us-east-1'})['HostedZone']['Id']
    change(r53, added, ('CREATE', record('app.added.private.test', values=('192.0.2.40',), ttl=0)))
    query(tasks[0], 'app.added.private.test', expected={'192.0.2.40'})
    target = authority('192.0.2.50', mode='truncated')
    forwarding = rule(resolver, first_vpc, 'native.private.test', [target['target']])
    system = rule(resolver, first_vpc, 'app.native.private.test', kind='SYSTEM', name='system')
    query(tasks[0], 'forward.native.private.test', expected={'192.0.2.50'})
    assert ('forward.native.private.test.', True) in target['queries']
    query(tasks[0], 'app.native.private.test', tcp=True, expected={'192.0.2.30'})
    query(tasks[1], 'forward.native.private.test', code=dns.rcode.NXDOMAIN)

    # Lost owners fail closed, including after ECS rebinds its scoped DNS listeners.
    peers['route53'][0].kill(); peers['route53'][0].wait(timeout=15)
    query(tasks[0], 'app.native.private.test', code=dns.rcode.SERVFAIL)
    process.kill(); process.wait(timeout=15)
    process, _ = start(True, '--dns-bind', '127.0.0.1:0')
    query(tasks[0], 'app.native.private.test', tcp=True, code=dns.rcode.SERVFAIL)
    services('route53')
    query(tasks[0], 'app.native.private.test', expected={'192.0.2.30'})
    peers['route53resolver'][0].kill(); peers['route53resolver'][0].wait(timeout=15)
    query(tasks[0], 'forward.native.private.test', code=dns.rcode.SERVFAIL)
    services('route53resolver')
    query(tasks[0], 'forward.native.private.test', expected={'192.0.2.50'})
    process.kill(); process.wait(timeout=15)
    process, _ = start()
    until(lambda: 'Restart with --dns-bind' in (root.parent / 'server.log').read_text())
    assert state(tasks[0]['taskArn'])['containers'][0]['runtimeId'] == tasks[0]['containers'][0]['runtimeId']
    process.kill(); process.wait(timeout=15)
    process, _ = start(True, '--dns-bind', '127.0.0.1:0')
    query(tasks[0], 'app.native.private.test', expected={'192.0.2.30'})
    query(tasks[1], 'app.native.private.test', expected={'192.0.2.11'})
    for task in tasks:
        assert state(task['taskArn'])['containers'][0]['runtimeId'] == task['containers'][0]['runtimeId']
    with sqlite3.connect(root.with_suffix('')) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%' OR name LIKE 'resolver_%' OR name='ec2_resources'").fetchall()
        network = json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?', [tasks[0]['taskArn']]).fetchone()[0])['network']
    helper = network['name'] + '-dns'
    before = json.loads(podman(root, 'inspect', helper))[0]['Id']
    podman(root, 'rm', '-f', helper)
    query(tasks[0], 'app.native.private.test', expected={'192.0.2.30'})
    assert json.loads(podman(root, 'inspect', helper))[0]['Id'] != before
    for task in tasks:
        ecs.stop_task(cluster='app', task=task['taskArn'])
        until(lambda: state(task['taskArn'], 'STOPPED'))
    until(lambda: not ec2.describe_network_interfaces()['NetworkInterfaces'])
    for policy in [forwarding, system]:
        resolver.disassociate_resolver_rule(ResolverRuleId=policy['Id'], VPCId=first_vpc)
        resolver.delete_resolver_rule(ResolverRuleId=policy['Id'])
    for vpc, subnet, group, _ in networks:
        ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    with sqlite3.connect(root.with_suffix('')) as db:
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
