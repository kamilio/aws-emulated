"""Native Kafka broker logs reach an independent CloudWatch Logs process."""
import os
import json
import shutil
import subprocess
from pathlib import Path
import sqlite3
import time

import pytest

from test_discovered_logs import services, events, pending, until
from test_msk_logging import create, files, logging, update, wait_message
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state, complete
from test_rds import client, error
from test_logs_cli import cli


def arguments():
    return ['--redpanda', os.environ.get('AWS_MOCK_REDPANDA', str(Path('.tools/redpanda/run').resolve()))]


def start(services, **kwargs):
    if 'ec2' not in services.endpoints: services('ec2')
    return services('kafka', *arguments(), **kwargs)


def test_native_broker_output_reaches_separate_logs(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    _, endpoint, database = start(services)
    api, arn = create(endpoint, ec2_endpoint=services.endpoints['ec2'])
    try:
        endpoints, _ = active(api, arn)
        group = '/aws/msk/logged'
        until(lambda: any('redpanda' in e['message'].lower() for e in events(logs, group)), timeout=5)
        assert len(logs.describe_log_streams(logGroupName=group)['logStreams']) == 2
        assert 'redpanda' in cli(logs.meta.endpoint_url, 'logs', 'tail', group, '--since', '1h').lower()
        kafka_roundtrip(settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt'), 'independent-broker-logs', b'real Kafka traffic')
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
    finally:
        api.delete_cluster(ClusterArn=arn)


def test_remote_outage_retains_large_output_after_cluster_deletion_and_restart(services):
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = start(services)
    api, arn = create(endpoint, ec2_endpoint=services.endpoints['ec2']); active(api, arn)
    group = '/aws/msk/logged'; path = files(database, arn)[0]
    until(lambda: events(logs, group)); until(lambda: pending(database) == 0)
    target.terminate(); assert target.wait(timeout=20) == 0
    with path.open('ab') as output:
        output.write(('~' * (2 * 1024 * 1024 + 123) + '界' * 100000 + '\nlast-independent-broker-record\n').encode())
    api.delete_cluster(ClusterArn=arn)
    assert not path.exists() and api.list_clusters()['ClusterInfoList'] == []
    assert pending(database) > 0
    source.kill(); source.wait(timeout=10)
    source, _, _ = start(services, discovery=False)
    services('logs')
    time.sleep(1.2)
    assert pending(database) > 0
    assert not any('last-independent-broker-record' in e['message'] for e in events(logs, group))
    source.terminate(); assert source.wait(timeout=20) == 0
    start(services)
    until(lambda: pending(database) == 0, timeout=45)
    received = events(logs, group)
    text = ''.join(e['message'] for e in received if e['message'].startswith(('~', '界')))
    assert text.count('~') == 2 * 1024 * 1024 + 123 and text.count('界') == 100000
    assert sum(e['message'] == 'last-independent-broker-record' for e in received) == 1 and '\ufffd' not in text


def test_explicit_group_validation_scope_stream_recreation_and_updates(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    for group in ['brokers-near', 'changed']:
        logs.create_log_group(logGroupName=group)
    _, endpoint, database = start(services)
    error('BadRequestException', create, endpoint=endpoint, ec2_endpoint=services.endpoints['ec2'], group='brokers')
    # An existing similarly named group, another account or another region cannot validate it.
    client(logs.meta.endpoint_url, 'logs', account='111122223333').create_log_group(logGroupName='foreign-account')
    client(logs.meta.endpoint_url, 'logs', region='eu-west-1').create_log_group(logGroupName='foreign-region')
    for group in ['foreign-account', 'foreign-region']:
        error('BadRequestException', create, endpoint=endpoint, ec2_endpoint=services.endpoints['ec2'], group=group)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0] == 0
    logs.create_log_group(logGroupName='brokers')
    api, arn = create(endpoint, 'brokers', ec2_endpoint=services.endpoints['ec2']); endpoints, _ = active(api, arn)
    try:
        path = files(database, arn)[0]
        until(lambda: events(logs, 'brokers')); until(lambda: pending(database) == 0)
        original = broker_state(database)
        logs.delete_log_group(logGroupName='brokers')
        with path.open('ab') as output: output.write(b'pending independent retarget\n')
        until(lambda: pending(database) > 0)
        time.sleep(1.2)
        assert logs.describe_log_groups(logGroupNamePrefix='brokers')['logGroups'][0]['logGroupName'] == 'brokers-near'
        before = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_monitoring BEFORE INSERT ON msk_operations BEGIN SELECT RAISE(FAIL,'monitoring failed'); END")
        error('InternalError', update, api=api, arn=arn, LoggingInfo=logging('changed'))
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion'] == before['CurrentVersion']
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT DISTINCT log_group FROM native_log_deliveries').fetchall() == [('brokers',)]
            db.execute('DROP TRIGGER fail_monitoring')
        complete(api, update(api, arn, LoggingInfo=logging('changed')))
        wait_message(logs, 'changed', 'pending independent retarget')
        assert broker_state(database) == original
        assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
        # Explicit groups stay deleted; their streams are recreated after the caller restores the group.
        until(lambda: pending(database) == 0)
        logs.delete_log_group(logGroupName='changed')
        with path.open('ab') as output: output.write(b'after independent group recreation\n')
        until(lambda: pending(database) > 0)
        logs.create_log_group(logGroupName='changed')
        wait_message(logs, 'changed', 'after independent group recreation')
        until(lambda: pending(database) == 0)
        complete(api, update(api, arn, LoggingInfo=logging(enabled=False)))
        with path.open('ab') as output: output.write(b'skipped while explicitly disabled\n')
        complete(api, update(api, arn, LoggingInfo=logging('changed')))
        with path.open('ab') as output: output.write(b'after reenabling independent logs\n')
        wait_message(logs, 'changed', 'after reenabling independent logs')
        assert not any(e['message'] == 'skipped while explicitly disabled' for e in events(logs, 'changed'))
    finally:
        api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('restart', [False, True])
def test_failed_final_checkpoint_retains_files_until_deletion_can_resume(services, restart):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = start(services)
    api, arn = create(endpoint, ec2_endpoint=services.endpoints['ec2']); active(api, arn)
    group = '/aws/msk/logged'; path = files(database, arn)[0]
    until(lambda: events(logs, group)); until(lambda: pending(database) == 0)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF offset ON msk_log_sources BEGIN SELECT RAISE(FAIL,'final capture failed'); END")
    with path.open('ab') as output: output.write(b'retained after failed final capture\n')
    error('InternalError', api.delete_cluster, ClusterArn=arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING'
    assert path.exists()
    assert not any('retained after failed final capture' in e['message'] for e in events(logs, group))
    if restart:
        source.kill(); source.wait(timeout=10)
        source, _, _ = start(services, discovery=False)
        assert path.exists() and api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING'
        source.terminate(); assert source.wait(timeout=20) == 0
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
    if restart: start(services)
    until(lambda: api.list_clusters()['ClusterInfoList'] == [])
    assert not path.exists()
    wait_message(logs, group, 'retained after failed final capture')
    until(lambda: pending(database) == 0)


def test_retarget_during_delivery_keeps_batch_until_new_destination_acknowledges(services):
    import json
    import threading
    import requests
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from test_service_discovery import publish
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    for group in ['before', 'after']: logs.create_log_group(logGroupName=group)
    _, endpoint, database = start(services)
    api, arn = create(endpoint, 'before', ec2_endpoint=services.endpoints['ec2']); active(api, arn)
    until(lambda: events(logs, 'before')); until(lambda: pending(database) == 0)
    waiting = threading.Event(); release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(logs.meta.endpoint_url, data=body,
                    headers={k:v for k,v in self.headers.items() if k.lower() != 'host'}, timeout=5)
            request = json.loads(body)
            if request.get('logGroupName') == 'before' and b'in-flight-retarget-record' in body:
                waiting.set(); release.wait(10)
            self.send_response(response.status_code)
            self.send_header('content-type', 'application/x-amz-json-1.0')
            self.send_header('content-length', str(len(response.content)))
            self.end_headers(); self.wfile.write(response.content)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    publish(database.parent.parent, {'kafka':endpoint, 'ec2':services.endpoints['ec2'], 'logs':f'http://127.0.0.1:{server.server_port}'})
    try:
        with files(database, arn)[0].open('ab') as output: output.write(b'in-flight-retarget-record\n')
        assert waiting.wait(10)
        started = time.monotonic()
        complete(api, update(api, arn, LoggingInfo=logging('after')))
        assert time.monotonic() - started < 3
        release.set()
        wait_message(logs, 'after', 'in-flight-retarget-record')
        until(lambda: pending(database) == 0)
        # The first destination accepted the in-flight request before configuration changed.
        wait_message(logs, 'before', 'in-flight-retarget-record')
    finally:
        release.set()
        publish(database.parent.parent, {'kafka':endpoint, 'ec2':services.endpoints['ec2'], 'logs':logs.meta.endpoint_url})
        server.shutdown(); server.server_close(); thread.join(timeout=5)
        api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_msk_and_separate_logs_lifecycle(services, tmp_path, version):
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    identity, _, _ = services('sts')
    source, endpoint, database = start(services)
    api = client(endpoint, 'kafka')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    work = tmp_path / 'terraform'; work.mkdir()
    fixture = Path('tests/terraform/standalone-msk-logs/main.tf').read_text()
    (work / 'main.tf').write_text(fixture.replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    env = {**os.environ, 'TF_VAR_discovery_file': str(tmp_path / 'endpoints.json'), 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*arguments):
        result = subprocess.run([terraform, *arguments], cwd=work, env=env, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    output = json.loads(run('output', '-json'))
    arn = output['cluster_arn']['value']; endpoints, _ = active(api, arn)
    group = '/aws/msk/kafka-development'
    until(lambda: any('redpanda' in e['message'].lower() for e in events(logs, group)))
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'independent-terraform-logs', b'persistent Terraform Kafka record')
    original = broker_state(database)
    for address, identifier in [('aws_msk_cluster.app', arn), ('aws_cloudwatch_log_group.brokers[0]', group)]:
        run('state', 'rm', address)
        run('import', '-input=false', '-no-color', address, identifier)
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated"}')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert broker_state(database) == original
    group = '/aws/msk/kafka-updated'
    with files(database, arn)[0].open('ab') as log: log.write(b'terraform independent destination changed\n')
    wait_message(logs, group, 'terraform independent destination changed')
    assert logs.describe_log_groups(logGroupNamePrefix='/aws/msk/kafka-development')['logGroups'] == []
    until(lambda: pending(database) == 0)
    source.kill(); source.wait(timeout=15)
    for process in (target, identity):
        process.terminate(); assert process.wait(timeout=20) == 0
    services('logs'); services('sts'); start(services); active(api, arn)
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer(dict(config, **{'group.id':'independent-restart', 'enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('independent-terraform-logs', 0, 0)])
        message = consumer.poll(20)
        assert message is not None and not message.error() and message.value() == b'persistent Terraform Kafka record'
    finally: consumer.close()
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    assert logs.list_tags_log_group(logGroupName=group)['tags'] == {'ManagedBy':'Terraform', 'Environment':'updated'}
    with files(database, arn)[0].open('ab') as log: log.write(b'after independent Terraform restart\n')
    wait_message(logs, group, 'after independent Terraform restart')
    until(lambda: pending(database) == 0)
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated","logging_enabled":false}')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert logs.describe_log_groups()['logGroups'] == []
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    assert api.list_clusters()['ClusterInfoList'] == []
    assert not list(database.with_suffix('.msk').glob('*/0/broker.log'))
    assert client(services.endpoints['ec2'], 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []


def test_default_capture_preserves_cluster_account_and_region(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    _, endpoint, database = start(services)
    ec2 = client(services.endpoints['ec2'], 'ec2', account='111122223333', region='eu-west-1')
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.94.{index}.0/24', AvailabilityZone=f'eu-west-1{zone}')['Subnet']['SubnetId'] for index,zone in enumerate(['a','b'])]
    api = client(endpoint, 'kafka', account='111122223333', region='eu-west-1')
    arn = api.create_cluster(ClusterName='scoped', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets':subnets, 'InstanceType':'kafka.t3.small'})['ClusterArn']
    try:
        active(api, arn)
        with files(database, arn)[0].open('ab') as output: output.write(b'scoped native broker log\n')
        until(lambda: any(e['message'] == 'scoped native broker log' for e in events(logs, '/aws/msk/scoped')))
        assert client(logs.meta.endpoint_url, 'logs').describe_log_groups()['logGroups'] == []
        assert client(logs.meta.endpoint_url, 'logs', account='111122223333').describe_log_groups()['logGroups'] == []
    finally: api.delete_cluster(ClusterArn=arn)


def test_explicit_same_named_group_stops_automatic_group_recreation(services):
    _, endpoint, target_database = services('logs')
    logs = client(endpoint, 'logs')
    _, endpoint, database = start(services)
    api, arn = create(endpoint, ec2_endpoint=services.endpoints['ec2']); active(api, arn)
    group = '/aws/msk/logged'
    try:
        until(lambda: events(logs, group)); until(lambda: pending(database) == 0)
        with sqlite3.connect(target_database) as db:
            db.execute("CREATE TRIGGER pause_delivery BEFORE INSERT ON logs_events WHEN NEW.message='queued before explicit policy' BEGIN SELECT RAISE(FAIL,'destination busy'); END")
        with files(database, arn)[0].open('ab') as output: output.write(b'queued before explicit policy\n')
        until(lambda: pending(database) > 0)
        complete(api, update(api, arn, LoggingInfo=logging(group)))
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT DISTINCT recreate_destination,create_stream FROM native_log_deliveries').fetchall() == [(0,1)]
        with sqlite3.connect(target_database) as db: db.execute('DROP TRIGGER pause_delivery')
        logs.delete_log_group(logGroupName=group)
        time.sleep(1.5)
        assert logs.describe_log_groups()['logGroups'] == [] and pending(database) > 0
        logs.create_log_group(logGroupName=group)
        wait_message(logs, group, 'queued before explicit policy')
    finally: api.delete_cluster(ClusterArn=arn)
