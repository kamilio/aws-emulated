"""Stack setup and application lifecycle through the public CLI."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest
import requests


@pytest.fixture
def launch(tmp_path):
    binary = os.environ.get('AWS_MOCK_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_BINARY to a combined CLI build')
    processes = []

    def start(*args, tls=False, runtime=(), services=None):
        command = [binary, *runtime, *(['--tls'] if tls else []), 'stack', '--data-dir', str(tmp_path / 'state'),
                   *[arg for service in (['aws=' + binary] if services is None else services) for arg in ['--service', service]], *args]
        with (tmp_path / 'stack.log').open('a') as log:
            process = subprocess.Popen(command, stdout=log, stderr=log)
        processes.append(process)
        return process

    yield start
    for process in processes:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill(); process.wait(timeout=5)
                pytest.fail((tmp_path / 'stack.log').read_text())


def wait_for(check, process, root):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if result := check():
            return result
        assert process.poll() is None, (root / 'stack.log').read_text()
        time.sleep(.05)
    raise AssertionError((root / 'stack.log').read_text())


def python(code, *args):
    return json.dumps([sys.executable, '-c', code, *map(str, args)])


DEPENDENCY_SERVER = r'''
import http.server,json,signal,ssl,sys,urllib.request
from pathlib import Path
context=ssl.create_default_context(cafile=sys.argv[3] or None)
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  self.send_response(200);self.end_headers();self.wfile.write(b'local dependency')
 def log_message(self,*args):pass
server=http.server.HTTPServer(('127.0.0.1',0),Handler)
def stop(*args):
 assert urllib.request.urlopen(sys.argv[2]+'/health',context=context,timeout=2).status==200
 Path(sys.argv[1]+'.drained').touch()
 raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[1]).write_text(json.dumps({'url':'http://127.0.0.1:'+str(server.server_port)}))
server.serve_forever()
'''


@pytest.mark.parametrize('tls', [False, True])
def test_combined_aws_mocks_and_ordered_setup(launch, tmp_path, tls):
    fixtures = tmp_path / 'fixtures.json'
    fixtures.write_text(json.dumps([{'method': 'POST', 'path': '/billing', 'response': {'status': 200, 'json': {'ok': True}}}]))
    first = python("from pathlib import Path; import sys; Path(sys.argv[1]).write_text(sys.argv[2])",
                   '${data}/first', '${s3}')
    second = python("from pathlib import Path; import sys; assert Path(sys.argv[1]).read_text() == sys.argv[2]; Path(sys.argv[3]).touch()",
                    '${data}/first', '${s3}', '${data}/second')
    app = python("from pathlib import Path; import sys,time; assert Path(sys.argv[1]).exists(); Path(sys.argv[2]).touch(); time.sleep(60)",
                 '${data}/second', tmp_path / 'started')
    process = launch('--mocks', str(fixtures), '--setup', first, '--setup', second, '--application', app, tls=tls)
    wait_for(lambda: (tmp_path / 'started').exists(), process, tmp_path)
    endpoints = json.loads((tmp_path / 'state/endpoints.json').read_text())['services']
    assert endpoints['s3'].startswith('http://')
    assert (tmp_path / 'state/first').read_text() == (endpoints['s3'].replace('http:', 'https:') if tls else endpoints['s3'])
    if tls:
        ca = tmp_path / 'state/ca.pem'
        assert requests.get(endpoints['s3'].replace('http:', 'https:') + '/health', verify=str(ca), timeout=2).status_code == 200
    assert requests.post(endpoints['http'] + '/billing', timeout=2).json() == {'ok': True}
    process.terminate()
    assert process.wait(timeout=15) == 0
    assert not (tmp_path / 'state/endpoints.json').exists()
    for service in ('aws', 'http'):
        assert not (tmp_path / f'state/{service}/endpoint.json').exists()


def test_setup_failure_prevents_application(launch, tmp_path):
    process = launch('--setup', python('raise SystemExit(7)'), '--application',
                     python('from pathlib import Path; import sys; Path(sys.argv[1]).touch()', tmp_path / 'unexpected'))
    assert process.wait(timeout=15) != 0
    assert not (tmp_path / 'unexpected').exists()
    assert not (tmp_path / 'state/aws/endpoint.json').exists()


@pytest.mark.parametrize('kind', ['application', 'dependency'])
def test_shutdown_failure_is_reported_after_services_stop(launch, tmp_path, kind):
    app = python('''
import signal,sys,time
from pathlib import Path
def stop(*args): raise SystemExit(7)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[1]).touch()
while True: time.sleep(.05)
''', tmp_path / 'started')
    process = launch('--' + kind, app)
    wait_for(lambda: (tmp_path / 'started').exists(), process, tmp_path)
    process.terminate()
    assert process.wait(timeout=15) != 0
    assert 'failed during shutdown' in (tmp_path / 'stack.log').read_text()
    assert not (tmp_path / 'state/endpoints.json').exists()
    assert not (tmp_path / 'state/aws/endpoint.json').exists()


def running(pid):
    # Orphans can remain zombies until the host's PID 1 reaps them.
    try:
        return Path(f'/proc/{pid}/stat').read_text().split(') ', 1)[1][0] != 'Z'
    except FileNotFoundError:
        return False


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux process inspection')
@pytest.mark.parametrize('mode', ['setup-success', 'setup-signal', 'application-exit'])
def test_process_groups_do_not_leak_descendants(launch, tmp_path, mode):
    child = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(120)"
    script = "import subprocess,sys,time; from pathlib import Path; p=subprocess.Popen([sys.executable,'-c',sys.argv[1]]); Path(sys.argv[2]).write_text(str(p.pid)); "
    script += 'time.sleep(120)' if mode == 'setup-signal' else 'raise SystemExit(0)'
    flag = '--application' if mode == 'application-exit' else '--setup'
    process = launch(flag, python(script, child, tmp_path / 'descendant'))
    wait_for(lambda: (tmp_path / 'descendant').exists(), process, tmp_path)
    pid = int((tmp_path / 'descendant').read_text())
    try:
        if mode == 'setup-signal':
            process.terminate()
        if mode != 'setup-success':
            assert process.wait(timeout=15) == (0 if mode == 'setup-signal' else 1)
        deadline = time.monotonic() + 5
        while running(pid) and time.monotonic() < deadline:
            time.sleep(.05)
        assert not running(pid)
    finally:
        if running(pid):
            os.kill(pid, signal.SIGKILL)


def test_application_drains_while_aws_is_available(launch, tmp_path):
    script = """
import json,signal,sys,time,urllib.request
from pathlib import Path

def stop(*args):
    services=json.loads(Path(sys.argv[4]).read_text())['services']
    assert services['s3']==sys.argv[1]
    assert urllib.request.urlopen(sys.argv[1]+'/health',timeout=2).status == 200
    Path(sys.argv[3]).touch()
    raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[2]).touch()
while True: time.sleep(.1)
"""
    process = launch('--application', python(script, '${s3}', tmp_path / 'started', tmp_path / 'drained', '${data}/endpoints.json'))
    wait_for(lambda: (tmp_path / 'started').exists(), process, tmp_path)
    process.terminate()
    assert process.wait(timeout=15) == 0
    assert (tmp_path / 'drained').exists()


def test_duplicate_services_rejected(launch, tmp_path):
    process = launch('--service', 'aws=' + os.environ['AWS_MOCK_BINARY'])
    assert process.wait(timeout=5) != 0
    assert 'Duplicate service' in (tmp_path / 'stack.log').read_text()


@pytest.mark.parametrize('explicit', [False, True])
def test_runtime_flags_override_environment_in_child_services(launch, tmp_path, monkeypatch, explicit):
    monkeypatch.setenv('AWS_MOCK_STANDARD_ON_DEMAND_VCPUS', '3')
    check = r'''
import boto3,sys
from pathlib import Path
api=boto3.client('service-quotas',endpoint_url=sys.argv[1],region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test')
assert api.get_service_quota(ServiceCode='ec2',QuotaCode='L-1216C47A')['Quota']['Value']==97
Path(sys.argv[2]).touch()
'''
    process = launch('--setup', python(check, '${servicequotas}', tmp_path / 'verified'),
                     runtime=['--standard-on-demand-vcpus=97'], services=None if explicit else [])
    wait_for(lambda: (tmp_path / 'verified').exists(), process, tmp_path)


@pytest.mark.parametrize('exists', [False, True])
def test_native_runtime_dependency_error_reaches_stack_command(launch, tmp_path, monkeypatch, exists):
    monkeypatch.setenv('AWS_MOCK_ECS_NATIVE', 'false')
    missing = str(tmp_path / 'missing qemu')
    if exists:
        Path(missing).write_text('#!/bin/sh\nexit 0\n')
        Path(missing).chmod(0o600)
    process = launch('--setup', python('raise SystemExit(7)'), runtime=['--ecs-native', '--qemu', missing])
    assert process.wait(timeout=15) != 0
    log = (tmp_path / 'stack.log').read_text()
    assert missing in log and 'Install QEMU and OpenSSH manually' in log


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires PostgreSQL and two Valkey runtimes')
def test_repeated_runtime_flags_start_independent_aurora_and_valkey_services(launch, tmp_path, monkeypatch):
    runtimes = os.environ.get('AWS_MOCK_CACHE_RUNTIMES', '').split(',')
    if len(runtimes) != 2: pytest.skip('Set AWS_MOCK_CACHE_RUNTIMES to Valkey 8 and 9 executables')
    services = [name + '=' + os.environ['AWS_MOCK_' + name.upper() + '_BINARY'] for name in ['rds', 'elasticache']]
    runtime = ['--postgres-bin', os.environ['AWS_MOCK_POSTGRES_BIN'], '--redis-server', os.environ['AWS_MOCK_REDIS_SERVER'],
               '--cache-runtime', runtimes[0], '--cache-runtime=' + runtimes[1]]
    monkeypatch.setenv('AWS_MOCK_CACHE_RUNTIMES', str(tmp_path / 'missing cache runtime'))
    monkeypatch.setenv('AWS_MOCK_POSTGRES_BIN', str(tmp_path / 'missing postgres'))
    provision = r'''
import boto3,json,sys
from pathlib import Path
def client(service, endpoint):
    return boto3.client(service, endpoint_url=endpoint, verify=sys.argv[3], region_name='us-east-1',
        aws_access_key_id='000000000000', aws_secret_access_key='test')
rds,cache=client('rds',sys.argv[1]),client('elasticache',sys.argv[2])
database=rds.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion='16',
    MasterUsername='developer',MasterUserPassword='local-password',DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
rds.create_db_instance(DBInstanceIdentifier='writer',DBClusterIdentifier='application',Engine='aurora-postgresql',DBInstanceClass='db.t3.medium')
nodes=[]
for major in ['8','9']:
    version=next(v['EngineVersion'] for v in cache.describe_cache_engine_versions(Engine='valkey')['CacheEngineVersions'] if v['EngineVersion'].startswith(major+'.'))
    node=cache.create_cache_cluster(CacheClusterId='cache'+major,CacheNodeType='cache.t3.micro',Engine='valkey',EngineVersion=version,
        NumCacheNodes=1,TransitEncryptionEnabled=True,SnapshotRetentionLimit=0)['CacheCluster']['CacheNodes'][0]['Endpoint']
    nodes.append(dict(endpoint=node,version=version))
Path(sys.argv[4]).write_text(json.dumps(dict(database=database['Endpoint'],port=database['Port'],nodes=nodes)))
'''
    check = r'''
import json,sys,psycopg,redis
from pathlib import Path
ca,state,marker=sys.argv[1:]
values=json.loads(Path(state).read_text())
with psycopg.connect(host=values['database'],port=values['port'],dbname='app',user='developer',password='local-password',
    sslmode='verify-full',sslrootcert=ca,connect_timeout=5) as connection:
    assert connection.execute('SELECT current_database(), pg_is_in_recovery()').fetchone()==('app',False)
for node in values['nodes']:
    with redis.Redis(host=node['endpoint']['Address'],port=node['endpoint']['Port'],ssl=True,ssl_ca_certs=ca,socket_timeout=5) as client:
        assert client.info('server')['valkey_version']==node['version']
        message=client.xadd('jobs',{'payload':b'work\x00\xff'})
        assert client.xrange('jobs',message,message)==[(message,{b'payload':b'work\x00\xff'})]
Path(marker).touch()
'''
    verify = python(check, '${ca}', '${data}/resources.json', tmp_path / 'verified')
    process = launch('--setup', python(provision, '${rds}', '${elasticache}', '${ca}', '${data}/resources.json'),
                     '--setup', verify, runtime=runtime, services=services, tls=True)
    wait_for(lambda: (tmp_path / 'verified').exists(), process, tmp_path)
    process.terminate(); assert process.wait(timeout=15) == 0
    (tmp_path / 'verified').unlink()
    process = launch('--setup', verify, runtime=runtime, services=services, tls=True)
    wait_for(lambda: (tmp_path / 'verified').exists(), process, tmp_path)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL and Redis')
def test_bundle_refreshes_after_setup_and_trusts_native_services_on_restart(launch, tmp_path, monkeypatch):
    runtime = ['--postgres-bin', os.environ['AWS_MOCK_POSTGRES_BIN'], '--redis-server', os.environ['AWS_MOCK_REDIS_SERVER']]
    monkeypatch.setenv('AWS_MOCK_POSTGRES_BIN', str(tmp_path / 'missing postgres'))
    monkeypatch.setenv('AWS_MOCK_REDIS_SERVER', str(tmp_path / 'missing redis'))
    provision = r'''
import boto3,json,sys
from pathlib import Path
from botocore.config import Config
endpoint,ca,state = sys.argv[1:]
def client(name):
    return boto3.client(name, endpoint_url=endpoint, verify=ca, region_name='us-east-1',
        aws_access_key_id='000000000000', aws_secret_access_key='test', config=Config(retries={'max_attempts':0}))
database = client('rds').create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro',
    Engine='postgres', EngineVersion='16', MasterUsername='developer', MasterUserPassword='local-password',
    DBName='application', AllocatedStorage=20, BackupRetentionPeriod=0)['DBInstance']['Endpoint']
cache = client('elasticache').create_cache_cluster(CacheClusterId='cache', CacheNodeType='cache.t3.micro',
    Engine='redis', EngineVersion='7.0', NumCacheNodes=1, SnapshotRetentionLimit=0,
    TransitEncryptionEnabled=True)['CacheCluster']['CacheNodes'][0]['Endpoint']
Path(state).write_text(json.dumps({'database':database,'cache':cache}))
'''
    check = r'''
import json,sys,requests,psycopg,ssl,socket
from pathlib import Path
endpoint,ca,state,marker = sys.argv[1:]
bundle=Path(ca).read_text()
assert bundle.count('-----BEGIN CERTIFICATE-----') == 3
assert 'PRIVATE KEY' not in bundle
assert requests.get(endpoint+'/health',verify=ca,timeout=5).status_code == 200
values=json.loads(Path(state).read_text())
database=values['database']
with psycopg.connect(host=database['Address'],port=database['Port'],dbname='application',user='developer',
    password='local-password',sslmode='verify-full',sslrootcert=ca,connect_timeout=5) as connection:
    assert connection.execute('SELECT 42').fetchone() == (42,)
cache=values['cache']
with ssl.create_default_context(cafile=ca).wrap_socket(socket.create_connection((cache['Address'],cache['Port']),timeout=5),server_hostname=cache['Address']) as connection:
    connection.sendall(b'*1\r\n$4\r\nPING\r\n')
    assert connection.recv(128)==b'+PONG\r\n'
Path(marker).touch()
'''
    setup = python(check, '${s3}', '${ca}', '${data}/resources.json', tmp_path / 'verified')
    process = launch('--setup', python(provision, '${s3}', '${ca}', '${data}/resources.json'), '--setup', setup, tls=True, runtime=runtime)
    wait_for(lambda: (tmp_path / 'verified').exists(), process, tmp_path)
    original = (tmp_path / 'state/ca.pem').read_bytes()
    process.terminate(); assert process.wait(timeout=15) == 0
    (tmp_path / 'verified').unlink()
    process = launch('--setup', setup, tls=True, runtime=runtime)
    wait_for(lambda: (tmp_path / 'verified').exists(), process, tmp_path)
    assert (tmp_path / 'state/ca.pem').read_bytes() == original


@pytest.mark.parametrize('tls', [False, True])
def test_dependency_available_during_setup_and_application_drain(launch, tmp_path, tls):

    setup = r'''
import json,sys,time,urllib.request
from pathlib import Path
path=Path(sys.argv[1]);deadline=time.monotonic()+8
while not path.exists() and time.monotonic()<deadline:time.sleep(.02)
url=json.loads(path.read_text())['url']
assert urllib.request.urlopen(url,timeout=2).read()==b'local dependency'
Path(sys.argv[2]).touch()
'''
    app = r'''
import json,signal,sys,time,urllib.request
from pathlib import Path
assert Path(sys.argv[2]).exists()
url=json.loads(Path(sys.argv[1]).read_text())['url']
def stop(*args):
 assert urllib.request.urlopen(url,timeout=2).read()==b'local dependency'
 Path(sys.argv[3]+'.drained').touch()
 raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[3]).touch()
while True:time.sleep(.1)
'''
    process = launch('--dependency', python(DEPENDENCY_SERVER, '${data}/dependency', '${s3}', '${ca}' if tls else ''),
        '--setup', python(setup, '${data}/dependency', '${data}/first'),
        '--setup', python(setup, '${data}/dependency', '${data}/second'),
        '--application', python(app, '${data}/dependency', '${data}/second', tmp_path/'started'), tls=tls)
    wait_for(lambda:(tmp_path/'started').exists(),process,tmp_path)
    process.terminate();assert process.wait(timeout=15)==0
    assert (tmp_path/'started.drained').exists()
    assert (tmp_path/'state/dependency.drained').exists()
    assert not (tmp_path/'state/endpoints.json').exists()
    assert not (tmp_path/'state/aws/endpoint.json').exists()


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux process inspection')
@pytest.mark.parametrize('during_setup', [False, True])
def test_dependency_failure_stops_stack_and_its_descendants(launch,tmp_path,during_setup):
    child="import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(120)"
    dependency=r'''
import subprocess,sys,time
from pathlib import Path
p=subprocess.Popen([sys.executable,'-c',sys.argv[1]])
Path(sys.argv[2]).write_text(str(p.pid))
while not Path(sys.argv[3]).exists():time.sleep(.02)
raise SystemExit(7)
'''
    blocked="from pathlib import Path;import sys,time;Path(sys.argv[1]).touch();time.sleep(120)"
    command=python(blocked,tmp_path/'trigger')
    process=launch('--dependency',python(dependency,child,tmp_path/'descendant',tmp_path/'trigger'),
        '--setup' if during_setup else '--application',command)
    wait_for(lambda:(tmp_path/'descendant').exists(),process,tmp_path)
    pid=int((tmp_path/'descendant').read_text())
    try:
        assert process.wait(timeout=15)==1
        assert not running(pid)
        assert not (tmp_path/'state/endpoints.json').exists()
        assert 'Dependency' in (tmp_path/'stack.log').read_text()
    finally:
        if running(pid):os.kill(pid,signal.SIGKILL)


@pytest.mark.parametrize('tls', [False, True])
def test_children_inherit_local_aws_configuration(launch, tmp_path, monkeypatch, tls):
    # Ambient profiles, per-service endpoints and session tokens must not win.
    monkeypatch.setenv('AWS_ACCESS_KEY_ID', 'ambient-key')
    monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'ambient-secret')
    monkeypatch.setenv('AWS_SESSION_TOKEN', 'ambient-token')
    monkeypatch.setenv('AWS_ENDPOINT_URL_S3', 'http://127.0.0.1:1')
    monkeypatch.setenv('AWS_ENDPOINT_URL_SECRETS_MANAGER', 'http://127.0.0.1:1')
    monkeypatch.setenv('AWS_PROFILE', 'missing-profile')
    probe = r'''
import boto3,json,os,sys,time
from pathlib import Path
assert os.environ['AWS_ACCESS_KEY_ID']=='123456789012'
assert os.environ['AWS_REGION']=='eu-west-1'
assert 'localhost.floci.io' in os.environ['AWS_ENDPOINT_URL_CLOUDFRONT_KEYVALUESTORE']
assert 'AWS_SESSION_TOKEN' not in os.environ
assert 'AWS_PROFILE' not in os.environ
s3=boto3.client('s3')
s3.create_bucket(Bucket='local-'+sys.argv[1],CreateBucketConfiguration={'LocationConstraint':'eu-west-1'})
secret=boto3.client('secretsmanager').create_secret(Name=sys.argv[1],SecretString='fixture')
assert ':eu-west-1:123456789012:' in secret['ARN']
if sys.argv[3]=='True':
 assert os.environ['AWS_CA_BUNDLE']==os.environ['NODE_EXTRA_CA_CERTS']
 assert s3.meta.endpoint_url.startswith('https://')
Path(sys.argv[2]).touch()
if sys.argv[1]!='setup':time.sleep(60)
'''
    process = launch('--account', '123456789012', '--region', 'eu-west-1',
        '--dependency', python(probe, 'dependency', tmp_path / 'dependency', tls),
        '--setup', python(probe, 'setup', tmp_path / 'setup', tls),
        '--application', python(probe, 'application', tmp_path / 'application', tls), tls=tls)
    wait_for(lambda: all((tmp_path / name).exists() for name in ('dependency', 'setup', 'application')), process, tmp_path)
    process.terminate()
    assert process.wait(timeout=15) == 0, (tmp_path / 'stack.log').read_text()


def test_saved_services_recover_before_mocks_bind(launch, tmp_path):
    # Delay AWS recovery so the old concurrent launcher reliably starts mocks first.
    wrapper = tmp_path / 'recover-aws'
    wrapper.write_text('#!' + sys.executable + '\n' + """
import os,sys,time
from pathlib import Path
endpoint = Path(sys.argv[sys.argv.index('--endpoint-file') + 1])
for _ in range(20):
    if (endpoint.parent.parent / 'http/endpoint.json').exists():
        (endpoint.parent.parent / 'mock-started-before-recovery').touch()
    time.sleep(.05)
os.execv(os.environ['AWS_MOCK_BINARY'], [os.environ['AWS_MOCK_BINARY'], *sys.argv[1:]])
""")
    wrapper.chmod(0o755)
    fixtures = tmp_path / 'fixtures.json'
    fixtures.write_text('[]')
    for _ in range(2):
        process = launch('--mocks', str(fixtures), services=['aws=' + str(wrapper)])
        wait_for(lambda: (tmp_path / 'state/endpoints.json').exists(), process, tmp_path)
        assert not (tmp_path / 'state/mock-started-before-recovery').exists()
        process.terminate()
        assert process.wait(timeout=15) == 0


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_stack_restart_recovers_saved_postgres_before_mocks(launch, tmp_path):
    import sqlite3
    from test_rds_instances import sql

    postgres = Path(os.environ['AWS_MOCK_POSTGRES_BIN']).resolve()
    version = subprocess.check_output([str(postgres / 'postgres'), '--version'], text=True).split()[-1].split('.')[0]
    fixtures = tmp_path / 'fixtures.json'
    fixtures.write_text('[]')
    state = tmp_path / 'state/aws/state.sqlite'
    runtime = ['--postgres-bin', str(postgres)]
    process = launch('--mocks', str(fixtures), runtime=runtime)
    endpoints = wait_for(lambda: json.loads((tmp_path / 'state/endpoints.json').read_text())['services']
                         if (tmp_path / 'state/endpoints.json').exists() else None, process, tmp_path)
    import boto3
    from botocore.config import Config
    api = boto3.client('rds', endpoint_url=endpoints['rds'], region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, read_timeout=30))
    instance = api.create_db_instance(DBInstanceIdentifier='saved', DBInstanceClass='db.t3.micro',
        Engine='postgres', EngineVersion=version, MasterUsername='developer',
        MasterUserPassword="local'pass\\word1", DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)['DBInstance']
    sql(postgres, instance, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    with sqlite3.connect(state) as db:
        original = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])
    for _ in range(2):
        process.terminate()
        assert process.wait(timeout=15) == 0
        process = launch('--mocks', str(fixtures), runtime=runtime)
        wait_for(lambda: (tmp_path / 'state/endpoints.json').exists(), process, tmp_path)
        restored = api.describe_db_instances(DBInstanceIdentifier='saved')['DBInstances'][0]
        assert restored['DBInstanceStatus'] == 'available'
        assert restored['Endpoint'] == instance['Endpoint']
        assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
        with sqlite3.connect(state) as db:
            current = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])
        assert current['Local']['NativePort'] == original['Local']['NativePort']

    # An external owner of a saved native port must leave the DB failed, never available.
    import socket
    process.terminate()
    assert process.wait(timeout=15) == 0
    with socket.socket() as occupied:
        occupied.bind(('127.0.0.1', original['Local']['NativePort']))
        occupied.listen()
        process = launch('--mocks', str(fixtures), runtime=runtime)
        wait_for(lambda: (tmp_path / 'state/endpoints.json').exists(), process, tmp_path)
        assert api.describe_db_instances(DBInstanceIdentifier='saved')['DBInstances'][0]['DBInstanceStatus'] == 'failed'
        process.terminate()
        assert process.wait(timeout=15) == 0
    process = launch('--mocks', str(fixtures), runtime=runtime)
    wait_for(lambda: (tmp_path / 'state/endpoints.json').exists(), process, tmp_path)
    assert api.describe_db_instances(DBInstanceIdentifier='saved')['DBInstances'][0]['DBInstanceStatus'] == 'available'
    assert sql(postgres, instance, state, 'SELECT value FROM saved') == '42'


def test_standalone_services_can_recover_concurrently(launch, tmp_path):
    script = '#!' + sys.executable + '\n' + """
import http.server,json,os,sys,time
from pathlib import Path
endpoint = Path(sys.argv[sys.argv.index('--endpoint-file') + 1])
endpoint.parent.mkdir(parents=True,exist_ok=True)
name = endpoint.parent.name
(endpoint.parent / 'recovering').touch()
other = 'rds' if name == 's3' else 's3'
for _ in range(40):
    if (endpoint.parent.parent / other / 'recovering').exists(): break
    time.sleep(.05)
else: raise SystemExit('Peer service was not started concurrently')
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write(json.dumps({'status':'running','services':{name:'running'}}).encode())
    def log_message(self,*args): pass
server = http.server.HTTPServer(('127.0.0.1',0),Handler)
endpoint.write_text(json.dumps({'pid':os.getpid(),'services':{name:'http://127.0.0.1:'+str(server.server_port)}}))
server.serve_forever()
"""
    services = []
    for name in ['s3', 'rds']:
        executable = tmp_path / name
        executable.write_text(script)
        executable.chmod(0o755)
        services.append(name + '=' + str(executable))
    process = launch(services=services)
    wait_for(lambda: (tmp_path / 'state/endpoints.json').exists(), process, tmp_path)
