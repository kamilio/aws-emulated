"""Kafka owns network reservations in a separate, independently restartable EC2."""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services, until
from test_msk_discovered_logs import arguments, start
from test_msk_logging import create, files
from test_msk_serverless import network, create as serverless, active as serverless_active, traffic
from test_msk_iam import oauth_config
from test_msk_tls import active, kafka_roundtrip, settings
from test_rds import client, error
from test_service_discovery import publish


def owned(ec2):
    return [row for row in ec2.describe_network_interfaces()['NetworkInterfaces'] if row.get('RequesterId') == 'amazon-msk']


def request(api, subnets, groups, name='isolated'):
    return api.create_cluster(ClusterName=name, KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets':subnets, 'SecurityGroups':groups, 'InstanceType':'kafka.t3.small'},
        LoggingInfo={'BrokerLogs':{'CloudWatchLogs':{'Enabled':False}}})['ClusterArn']


def test_provisioned_interfaces_protect_network_across_both_restarts(services):
    ec2_process, ec2_endpoint, ec2_database = services('ec2')
    source, endpoint, database = start(services)
    ec2, vpc, subnets, group = network(ec2_endpoint)
    before = {s['SubnetId']:s['AvailableIpAddressCount'] for s in ec2.describe_subnets(SubnetIds=subnets)['Subnets']}
    api = client(endpoint, 'kafka')
    arn = request(api, subnets, [group]); endpoints, _ = active(api, arn)
    interfaces = owned(ec2)
    assert len(interfaces) == 2
    for row in interfaces:
        assert row['RequesterManaged'] and row['Status'] == 'in-use'
        assert row['Groups'] == [{'GroupId':group, 'GroupName':'serverless'}]
        assert ec2.describe_subnets(SubnetIds=[row['SubnetId']])['Subnets'][0]['AvailableIpAddressCount'] == before[row['SubnetId']] - 1
        error('OperationNotPermitted', ec2.delete_network_interface, NetworkInterfaceId=row['NetworkInterfaceId'])
        error('OperationNotPermitted', ec2.modify_network_interface_attribute, NetworkInterfaceId=row['NetworkInterfaceId'], Description={'Value':'steal'})
        error('OperationNotPermitted', ec2.assign_private_ip_addresses, NetworkInterfaceId=row['NetworkInterfaceId'], SecondaryPrivateIpAddressCount=1)
        error('DependencyViolation', ec2.delete_subnet, SubnetId=row['SubnetId'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config, 'independent-network', b'remote EC2 owner')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ec2_resources'").fetchone()
        assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 1
    with sqlite3.connect(ec2_database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='msk_clusters'").fetchone()
    source.kill(); source.wait(timeout=10)
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    source, restored, _ = start(services)
    assert restored == endpoint
    assert active(api, arn)[0]['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    assert owned(ec2) == interfaces
    ec2_process.kill(); ec2_process.wait(timeout=10)
    kafka_roundtrip(config, 'while-ec2-unavailable', b'Kafka remains available')
    source.kill(); source.wait(timeout=10)
    start(services)
    assert active(api, arn)[0]['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    kafka_roundtrip(config, 'restart-without-ec2', b'Kafka restores independently')
    _, restored_ec2, _ = services('ec2'); assert restored_ec2 == ec2_endpoint
    assert owned(ec2) == interfaces
    kafka_roundtrip(config, 'after-network-restart', b'independent restarts')
    api.delete_cluster(ClusterArn=arn)
    assert owned(ec2) == []
    for subnet in subnets:
        assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == before[subnet]
        ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_vpc(VpcId=vpc)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0


def test_serverless_multiple_vpcs_and_remote_default_security_groups(services):
    _, ec2_endpoint, _ = services('ec2')
    _, endpoint, database = start(services)
    first, second = network(ec2_endpoint), network(ec2_endpoint, 1)
    api = client(endpoint, 'kafka')
    error('BadRequestException', serverless, api=api, configs=[{'SubnetIds':first[2], 'SecurityGroupIds':[first[3]]}, {'SubnetIds':second[2], 'SecurityGroupIds':[first[3]]}])
    assert owned(first[0]) == []
    arn = serverless(api, [{'SubnetIds':first[2], 'SecurityGroupIds':[first[3]]}, {'SubnetIds':second[2]}])
    info, endpoints = serverless_active(api, arn)
    assert len(owned(first[0])) == 4
    default = second[0].describe_security_groups(Filters=[{'Name':'vpc-id','Values':[second[1]]}, {'Name':'group-name','Values':['default']}])['SecurityGroups'][0]['GroupId']
    assert info['Serverless']['VpcConfigs'][1]['SecurityGroupIds'] == [default]
    traffic(oauth_config(endpoints, database), 'remote-serverless')
    api.delete_cluster(ClusterArn=arn)
    assert owned(first[0]) == []


def test_failed_validation_and_cluster_commit_release_all_remote_allocations(services):
    _, ec2_endpoint, ec2_database = services('ec2')
    _, endpoint, database = start(services)
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'kafka')
    initial = ec2.describe_subnets(SubnetIds=subnets)['Subnets']
    for ids, groups in [(subnets[:1]*2,[group]), (subnets,['sg-missing']), (subnets,[group,group])]:
        error('BadRequestException', request, api=api, subnets=ids, groups=groups)
    for other in [client(endpoint, 'kafka', account='111122223333'), client(endpoint, 'kafka', region='eu-west-1')]:
        error('BadRequestException', request, api=other, subnets=subnets, groups=[group])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_msk_commit BEFORE INSERT ON msk_clusters BEGIN SELECT RAISE(FAIL,'cluster commit failed'); END")
    error('InternalError', request, api=api, subnets=subnets, groups=[group])
    assert owned(ec2) == [] and ec2.describe_subnets(SubnetIds=subnets)['Subnets'] == initial
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_msk_commit')
    arn = request(api, subnets, [group]); active(api, arn)
    with sqlite3.connect(ec2_database) as db: receipts = db.execute('SELECT count(*) FROM ec2_msk_networks').fetchone()[0]
    error('ConflictException', request, api=api, subnets=subnets, groups=[group])
    assert len(owned(ec2)) == 2
    with sqlite3.connect(ec2_database) as db: assert db.execute('SELECT count(*) FROM ec2_msk_networks').fetchone()[0] == receipts
    api.delete_cluster(ClusterArn=arn)
    assert owned(ec2) == []


def test_ec2_outage_and_failed_release_checkpoint_preserve_deletion_intent(services):
    target, ec2_endpoint, ec2_database = services('ec2')
    source, endpoint, database = start(services)
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'kafka')
    arn = request(api, subnets, [group]); active(api, arn)
    target.kill(); target.wait(timeout=10)
    error('InternalError', api.delete_cluster, ClusterArn=arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING'
    assert files(database, arn)[0].exists()
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(ec2_database) as db:
        db.execute("CREATE TRIGGER fail_release BEFORE UPDATE OF released ON ec2_msk_networks BEGIN SELECT RAISE(FAIL,'release failed'); END")
    services('ec2')
    start(services)
    time.sleep(1.2)
    assert len(owned(ec2)) == 2
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    with sqlite3.connect(ec2_database) as db: db.execute('DROP TRIGGER fail_release')
    until(lambda: api.list_clusters()['ClusterInfoList'] == [])
    assert owned(ec2) == [] and not files(database, arn)[0].exists()


def test_late_acquisition_cannot_recreate_released_network(services):
    _, endpoint, _ = services('ec2')
    ec2, _, subnets, group = network(endpoint)
    owner = 'arn:aws:kafka:us-east-1:000000000000:cluster/cancelled/id-1'
    with requests.Session() as http:
        http.trust_env = False
        headers = {'Authorization':'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=local'}
        def call(action, **values):
            return http.post(endpoint, headers=dict(headers, **{'x-amz-target':'AwsEmulatedEc2.'+action}), json={'owner':owner,**values}, timeout=5)
        assert call('ReleaseMskNetwork').status_code == 200
        assert call('AcquireMskNetwork', configs=[{'subnetIds':subnets,'securityGroupIds':[group]}]).status_code == 400
        assert owned(ec2) == []


def test_crash_after_ec2_accepts_acquisition_recovers_without_shared_state(services):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    _, ec2_endpoint, _ = services('ec2')
    source, endpoint, database = start(services)
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'kafka')
    accepted, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(ec2_endpoint, data=body, headers={k:v for k,v in self.headers.items() if k.lower() != 'host'}, timeout=5)
            if self.headers.get('x-amz-target','').endswith('.AcquireMskNetwork'):
                accepted.set(); release.wait(15)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length',str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass

    proxy = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=proxy.serve_forever,daemon=True); thread.start()
    publish(database.parent.parent, {'ec2':f'http://127.0.0.1:{proxy.server_port}', 'kafka':endpoint})
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(request, api, subnets, [group])
            assert accepted.wait(10)
            assert api.list_clusters()['ClusterInfoList'] == []  # Network IO holds no Kafka database lock.
            assert len(owned(ec2)) == 2
            source.kill(); source.wait(timeout=10)
            release.set()
            with pytest.raises(Exception): future.result(timeout=10)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 1
            assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0] == 0
        publish(database.parent.parent, {'ec2':ec2_endpoint, 'kafka':endpoint})
        source, _, _ = start(services, discovery=False)
        assert len(owned(ec2)) == 2
        error('DependencyViolation', ec2.delete_security_group, GroupId=group)
        source.terminate(); assert source.wait(timeout=20) == 0
        start(services)
        until(lambda: owned(ec2) == [])
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0
    finally:
        release.set(); proxy.shutdown(); proxy.server_close(); thread.join(timeout=5)


def test_allocation_and_source_intent_checkpoints_are_atomic(services):
    _, ec2_endpoint, ec2_database = services('ec2')
    _, endpoint, database = start(services)
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'kafka')
    before = ec2.describe_subnets(SubnetIds=subnets)['Subnets']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_intent BEFORE INSERT ON msk_networks BEGIN SELECT RAISE(FAIL,'intent failed'); END")
    error('InternalError', request, api=api, subnets=subnets, groups=[group])
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_intent')
    with sqlite3.connect(ec2_database) as db:
        assert db.execute('SELECT count(*) FROM ec2_msk_networks').fetchone()[0] == 0
        db.execute("CREATE TRIGGER fail_allocation BEFORE INSERT ON ec2_msk_networks WHEN NEW.released=0 BEGIN SELECT RAISE(FAIL,'allocation checkpoint failed'); END")
    error('InternalError', request, api=api, subnets=subnets, groups=[group])
    assert owned(ec2) == [] and ec2.describe_subnets(SubnetIds=subnets)['Subnets'] == before
    with sqlite3.connect(ec2_database) as db: db.execute('DROP TRIGGER fail_allocation')
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0


def test_failed_creation_cleanup_survives_another_crash(services):
    _, ec2_endpoint, ec2_database = services('ec2')
    source, endpoint, database = start(services)
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'kafka')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_commit BEFORE INSERT ON msk_clusters BEGIN SELECT RAISE(FAIL,'commit failed'); END")
    with sqlite3.connect(ec2_database) as db:
        db.execute("CREATE TRIGGER fail_release BEFORE UPDATE OF released ON ec2_msk_networks BEGIN SELECT RAISE(FAIL,'release failed'); END")
    error('InternalError', request, api=api, subnets=subnets, groups=[group])
    assert api.list_clusters()['ClusterInfoList'] == [] and len(owned(ec2)) == 2
    source.kill(); source.wait(timeout=10)
    start(services)
    assert len(owned(ec2)) == 2
    with sqlite3.connect(ec2_database) as db: db.execute('DROP TRIGGER fail_release')
    until(lambda: owned(ec2) == [])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0


def test_combined_network_catalog_can_discover_only_logs(services, emulator):
    import os
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_MSK_BINARY to a combined MSK/EC2 executable')
    _, logs_endpoint, logs_database = services('logs')
    _, endpoint, database = emulator('--service-endpoints', str(logs_database.parent.parent/'endpoints.json'), executable=binary)
    api, arn = create(endpoint)
    active(api, arn)
    from test_discovered_logs import events
    logs = client(logs_endpoint,'logs')
    until(lambda: events(logs,'/aws/msk/logged'))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0
    api.delete_cluster(ClusterArn=arn)


def test_launcher_runs_ec2_and_kafka_without_docker_and_preserves_endpoints(tmp_path):
    import os
    import subprocess
    kafka, ec2 = os.environ.get('AWS_MOCK_KAFKA_BINARY'), os.environ.get('AWS_MOCK_EC2_BINARY')
    if not kafka or not ec2: pytest.skip('Set standalone Kafka and EC2 binaries')
    env = {**os.environ, 'AWS_MOCK_REDPANDA':arguments()[1], 'AWS_MOCK_DOCKER':'/does-not-exist'}
    command = [kafka,'stack','--data-dir',str(tmp_path),'--service','kafka='+kafka,'--service','ec2='+ec2]
    processes = []
    def launch():
        with (tmp_path/'launcher.log').open('a') as output:
            process = subprocess.Popen(command,env=env,stdout=output,stderr=output)
        processes.append(process)
        def ready():
            assert process.poll() is None, (tmp_path/'launcher.log').read_text()
            path = tmp_path/'endpoints.json'
            if path.exists():
                value = json.loads(path.read_text())
                if value['pid'] == process.pid: return value['services']
        return process, until(ready,timeout=30)
    try:
        process, endpoints = launch()
        assert set(endpoints) == {'kafka','ec2'}
        ec2_api, _, subnets, group = network(endpoints['ec2'])
        api = client(endpoints['kafka'],'kafka')
        arn = request(api,subnets,[group]); brokers,_ = active(api,arn)
        interfaces = owned(ec2_api)
        process.terminate(); assert process.wait(timeout=30) == 0
        _, restored = launch(); assert restored == endpoints
        assert active(api,arn)[0]['BootstrapBrokerStringTls'] == brokers['BootstrapBrokerStringTls']
        assert owned(ec2_api) == interfaces
        kafka_roundtrip(settings(brokers['BootstrapBrokerStringTls'],tmp_path/'kafka/state.msk/ca.crt'), 'native-stack-network', b'launcher Kafka')
        api.delete_cluster(ClusterArn=arn)
        assert owned(ec2_api) == []
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait(timeout=5)
                    raise


def test_legacy_combined_database_survives_upgrade_and_kafka_only_selection(emulator):
    import os
    from confluent_kafka import Consumer, TopicPartition
    old = os.environ.get('AWS_MOCK_MSK_PRE_NETWORK_BINARY')
    full = os.environ.get('AWS_MOCK_MSK_BINARY')
    kafka = os.environ.get('AWS_MOCK_KAFKA_BINARY')
    if not old or not full or not kafka: pytest.skip('Set old full, current full and Kafka-only binaries')
    process, endpoint, database = emulator(executable=old)
    api, arn = create(endpoint); brokers, _ = active(api,arn)
    config = settings(brokers['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'before-network-upgrade',b'preserve legacy broker data')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='msk_networks'").fetchone()
        resources = db.execute('SELECT account,region,kind,id,document FROM ec2_resources ORDER BY account,region,kind,id').fetchall()
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=kafka)
    assert active(api,arn)[0]['BootstrapBrokerStringTls'] == brokers['BootstrapBrokerStringTls']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT account,region,kind,id,document FROM ec2_resources ORDER BY account,region,kind,id').fetchall() == resources
        assert db.execute('SELECT count(*) FROM msk_networks').fetchone()[0] == 0
    consumer = Consumer(dict(config, **{'group.id':'network-upgrade','enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('before-network-upgrade',0,0)])
        record = consumer.poll(15)
        assert record and not record.error() and record.value() == b'preserve legacy broker data'
    finally: consumer.close()
    process.terminate(); assert process.wait(timeout=20) == 0
    emulator(executable=full)
    assert active(api,arn)[0]['BootstrapBrokerStringTls'] == brokers['BootstrapBrokerStringTls']
    api.delete_cluster(ClusterArn=arn)
