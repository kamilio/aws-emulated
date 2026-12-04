import datetime as dt
import hashlib
import os
import sqlite3
import time

import pytest

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_cloudwatch_metrics import client as cloudwatch
from test_discovered_logs import services, until
from test_ecs_native import native
from test_ecs_native_network import podman

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' and os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires an ECS container runtime')

WORKLOAD = '''import pathlib,time
memory=None
while True:
 if pathlib.Path('/load-high').exists():
  if memory is None: memory=bytearray(40*1024*1024)
  until=time.monotonic()+.08
  while time.monotonic()<until: pass
  time.sleep(.02)
 else:
  memory=None
  time.sleep(.1)
'''
DIMS = [{'Name': 'ClusterName', 'Value': 'app'}, {'Name': 'ServiceName', 'Value': 'web'}]


def service(api, timeout=150):
    api.create_cluster(clusterName='app')
    definition(api, cpu='256', memory='128', containerDefinitions=[{
        'name': 'worker', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'],
        'command': [WORKLOAD], 'memory': 128, 'cpu': 256, 'stopTimeout': 1,
    }])
    api.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=1)
    settled(api, timeout=timeout)
    return running(api)[0]['containers'][0]['runtimeId']


def samples(database, after=0):
    with sqlite3.connect(database) as db:
        return db.execute("""SELECT s.id,m.name,s.sum,s.timestamp FROM cloudwatch_samples s
            JOIN cloudwatch_metrics m ON s.metric=m.id
            WHERE m.namespace='AWS/ECS' AND s.timestamp>? ORDER BY s.id""", [after]).fetchall()


def measured(database, after=0, predicate=lambda values: True):
    deadline = time.monotonic() + 65
    values = {}
    while time.monotonic() < deadline:
        values = {name: value for _, name, value, _ in samples(database, after)}
        if set(values) == {'CPUUtilization', 'MemoryUtilization'} and predicate(values):
            return values
        time.sleep(.1)
    raise AssertionError((values, database.with_name('server.log').read_text()))


@pytest.fixture(params=['combined', 'independent', 'native'])
def metrics_runtime(request, emulator, services, monkeypatch):
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if request.param == 'native' else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    if request.param == 'combined':
        process, endpoint, database, owner = request.getfixturevalue('runtime')
        yield process, endpoint, database, owner, endpoint, database, lambda: start(emulator)
        return
    _, destination, metrics_database = services('cloudwatch')
    if request.param == 'native':
        process, endpoint, _, root, launch = request.getfixturevalue('native')
        database = root.with_suffix('')
        owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
        monkeypatch.setattr(__name__+'.docker', lambda *args: podman(root, *args))
        def restart():
            process, endpoint = launch()
            return process, endpoint, database
        yield process, endpoint, database, owner, destination, metrics_database, restart
        return
    process, endpoint, database = services('ecs')
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    try:
        yield process, endpoint, database, owner, destination, metrics_database, lambda: services('ecs')
    finally:
        services.stop()
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)


def test_native_load_metrics_sdk_scope_restart_and_zero_tasks(metrics_runtime, request):
    native_mode = request.node.callspec.params['metrics_runtime'] == 'native'
    process, endpoint, database, owner, destination, metrics_database, restart = metrics_runtime
    ecs = client(endpoint); cw = cloudwatch(destination, account='000000000000')
    native = service(ecs, timeout=900 if native_mode else 150)
    docker('exec', native, 'touch', '/load-high')
    high = measured(metrics_database, time.time(), lambda v: v['CPUUtilization'] > 40 and v['MemoryUtilization'] > 25)
    assert high['CPUUtilization'] < 120 and high['MemoryUtilization'] < 100
    metrics = cw.list_metrics(Namespace='AWS/ECS')['Metrics']
    assert {m['MetricName'] for m in metrics} == {'CPUUtilization', 'MemoryUtilization'}
    assert all(m['Dimensions'] == DIMS for m in metrics)
    for name in ['CPUUtilization', 'MemoryUtilization']:
        points = cw.get_metric_statistics(Namespace='AWS/ECS', MetricName=name, Dimensions=DIMS,
            StartTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(minutes=5),
            EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=1), Period=60,
            Statistics=['Average', 'Minimum', 'Maximum', 'SampleCount'], Unit='Percent')['Datapoints']
        assert points and all(p['Minimum'] <= p['Average'] <= p['Maximum'] for p in points)
    for other in [cloudwatch(destination, account='111111111111'), cloudwatch(destination, region='eu-west-1', account='000000000000')]:
        assert other.list_metrics(Namespace='AWS/ECS')['Metrics'] == []
    docker('exec', native, 'rm', '/load-high')
    low = measured(metrics_database, time.time(), lambda v: v['CPUUtilization'] < 10 and v['MemoryUtilization'] < 20)
    assert low['MemoryUtilization'] < high['MemoryUtilization'] / 2
    if native_mode:
        # Shared-memory pages are application memory, even without anonymous growth.
        raw = docker('exec', native, 'python3', '-c', "f=open('/dev/shm/load','wb'); block=b'x'*1048576; [f.write(block) for _ in range(40)]; f.close(); print(open('/sys/fs/cgroup/memory.stat').read())")
        shared = {name: int(value) for name, value in (line.split() for line in raw.splitlines() if line.strip())}
        assert shared['shmem'] >= 32*1024*1024, shared
        measured(metrics_database, time.time(), lambda v: v['MemoryUtilization'] > 25)
        docker('exec', native, 'rm', '/dev/shm/load')
        measured(metrics_database, time.time(), lambda v: v['MemoryUtilization'] < 20)
        # File cache must not look like application memory and trigger scaling.
        raw = docker('exec', native, 'python3', '-c', "import os; f=open('/cached-data','wb'); block=b'x'*1048576; [f.write(block) for _ in range(64)]; f.flush(); os.fsync(f.fileno()); f.close(); print(open('/sys/fs/cgroup/memory.stat').read())")
        cache = {name: int(value) for name, value in (line.split() for line in raw.splitlines() if line.strip())}
        assert cache['inactive_file'] >= 32*1024*1024, cache
        measured(metrics_database, time.time(), lambda v: v['MemoryUtilization'] < 20)
        docker('exec', native, 'rm', '/cached-data')
    # Start early in a slot, publish once, then crash and restart in that slot.
    process.terminate(); process.wait(timeout=15)
    while time.time() % 20 > 2: time.sleep(.1)
    after = time.time()
    process, _, _ = restart()
    measured(metrics_database, after)
    before = samples(metrics_database)
    process.kill(); process.wait(timeout=15); restart()
    time.sleep(1)
    assert samples(metrics_database) == before
    assert running(ecs)[0]['containers'][0]['runtimeId'] == native
    # A standalone task can spoof the group label but must never enter service metrics.
    standalone = ecs.run_task(cluster='app', taskDefinition='app', group='service:web')['tasks'][0]['taskArn']
    wait(ecs, standalone, 'RUNNING')
    ecs.update_service(cluster='app', service='web', desiredCount=0); settled(ecs)
    before = samples(metrics_database)
    time.sleep(22)
    assert samples(metrics_database) == before
    ecs.stop_task(cluster='app', task=standalone); wait(ecs, standalone, 'STOPPED')
    if native_mode: until(lambda: (database.with_suffix('.sqlite.ecs')/'stopping').exists(), timeout=180)
    else: empty(owner)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker')
def test_failed_checkpoint_rolls_back_metrics_then_recovers_and_preserves_module_state(runtime, emulator, services, tmp_path):
    process, endpoint, database, owner = runtime
    ecs = client(endpoint)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_metric_checkpoint BEFORE INSERT ON ecs_metric_checkpoints WHEN NEW.slot>=0
            BEGIN SELECT RAISE(FAIL,'injected metric checkpoint failure'); END""")
    native = service(ecs)
    deadline = time.monotonic()+45
    while time.monotonic() < deadline:
        if 'injected metric checkpoint failure' in database.with_name('server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError(database.with_name('server.log').read_text())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_metrics').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM ecs_metric_checkpoints WHERE slot>=0').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_metric_checkpoint')
    process.kill(); process.wait(timeout=15); process, _, _ = start(emulator)
    measured(database)
    reduced = os.environ.get('AWS_MOCK_ECS_NO_CLOUDWATCH_BINARY')
    if reduced:
        process.terminate(); process.wait(timeout=15)
        before = samples(database)
        # Migrate a legacy checkpoint, then remove CloudWatch with a remote destination available.
        with sqlite3.connect(database) as db:
            db.execute('ALTER TABLE ecs_metric_checkpoints DROP COLUMN owner')
        _, _, remote_database = services('cloudwatch')
        process, _, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=reduced)
        settled(ecs)
        assert running(ecs)[0]['containers'][0]['runtimeId'] == native
        time.sleep(22)
        assert samples(database) == before
        assert samples(remote_database) == []
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT owner FROM ecs_metric_checkpoints').fetchone()[0]=='local'
        process.terminate(); process.wait(timeout=15); start(emulator)
        measured(database, time.time())
        assert running(ecs)[0]['containers'][0]['runtimeId'] == native
    ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True); empty(owner)
