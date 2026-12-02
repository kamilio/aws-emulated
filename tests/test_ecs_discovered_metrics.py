"""Real container measurements survive failures across independent ECS and CloudWatch."""
import hashlib
import os
import sqlite3
import subprocess
import time
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_ec2_discovered_metrics import delayed
from test_ecs import client
from test_ecs_metrics import service, samples, measured as wait_metrics
from test_ecs_runtime import docker, empty
from test_ecs_services import settled
from test_ecs_service_runtime import running

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


def checkpoint(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT slot FROM ecs_metric_checkpoints').fetchone()[0]


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM ecs_metric_pending').fetchone()[0]


def freeze(s):
    with sqlite3.connect(s.database) as db:
        db.execute('UPDATE ecs_metric_checkpoints SET slot=?', (int(time.time())+3600,))


def measure(s):
    previous = int(time.time())//20*20-20
    with sqlite3.connect(s.database) as db:
        db.execute('UPDATE ecs_metric_checkpoints SET slot=?', (previous,))
    until(lambda: checkpoint(s.database)>previous, timeout=35)
    freeze(s)


@pytest.fixture
def measured(services, tmp_path):
    cp, ce, cd = services('cloudwatch')
    process, endpoint, database = services('ecs')
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    s = SimpleNamespace(process=process, endpoint=endpoint, database=database, api=client(endpoint), cp=cp, ce=ce, cd=cd, root=tmp_path, owner=owner)
    try:
        s.native = service(s.api)
        wait_metrics(cd)
        freeze(s)
        until(lambda: pending(database)==0)
        yield s
    finally:
        if s.process.poll() is None:
            s.process.terminate(); s.process.wait(timeout=20)
        services.stop()
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner='+owner).split()
        if ids: docker('rm', '-fv', *ids)


@pytest.mark.parametrize('failure', ['lost-reply', 'source-crash', 'source-checkpoint', 'destination-checkpoint'])
def test_native_retries_do_not_duplicate_metrics(measured, services, failure):
    s = measured
    before = len(samples(s.cd))
    if failure == 'destination-checkpoint':
        with sqlite3.connect(s.cd) as db:
            db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON cloudwatch_metric_receipts BEGIN SELECT RAISE(ABORT,'failed metric receipt'); END")
    with delayed(s, services, 'cloudwatch', lose=failure=='lost-reply') as (entered, release, calls):
        measure(s); assert entered.wait(5)
        assert len(samples(s.cd)) == before + (0 if failure=='destination-checkpoint' else 2)
        if failure == 'source-crash':
            s.process.kill(); s.process.wait(timeout=15)
        elif failure == 'source-checkpoint':
            with sqlite3.connect(s.database) as db:
                db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON ecs_metric_pending BEGIN SELECT RAISE(ABORT,'failed metric acknowledgement'); END")
        elif failure == 'destination-checkpoint':
            with sqlite3.connect(s.cd) as db: db.execute('DROP TRIGGER fail_receipt')
        release.set()
        if failure == 'source-checkpoint':
            until(lambda: 'failed metric acknowledgement' in s.database.with_name('server.log').read_text())
            with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER fail_ack')
    if failure == 'source-crash': s.process, _, _ = services('ecs')
    until(lambda: pending(s.database)==0)
    assert len(samples(s.cd)) == before+2
    s.cp.kill(); s.cp.wait(timeout=15); s.cp, _, _ = services('cloudwatch')
    assert len(samples(s.cd)) == before+2
    assert running(s.api)[0]['containers'][0]['runtimeId'] == s.native
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT owner FROM ecs_metric_checkpoints').fetchone()[0] == 'remote'
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchone()


def test_outage_preserves_collection_and_service_updates(measured, services):
    s = measured
    before = len(samples(s.cd))
    s.cp.kill(); s.cp.wait(timeout=15)
    measure(s)
    assert pending(s.database)==1
    docker('exec', s.native, 'touch', '/load-high')
    s.api.update_service(cluster='app', service='web', healthCheckGracePeriodSeconds=9)
    measure(s)
    assert pending(s.database)==2
    assert running(s.api)[0]['containers'][0]['runtimeId']==s.native
    s.cp, _, _ = services('cloudwatch')
    until(lambda: pending(s.database)==0)
    assert len(samples(s.cd))==before+4
    # Retries may arrive out of order; CloudWatch preserves each observation's timestamp.
    values = {name:value for _,name,value,_ in sorted(samples(s.cd), key=lambda row: row[3])}
    assert values['MemoryUtilization']>25 and values['CPUUtilization']>40


@pytest.mark.parametrize("failure", ["staging", "checkpoint"])
def test_failed_staging_rolls_back_checkpoint(measured, failure):
    s = measured
    before = samples(s.cd)
    previous = int(time.time())//20*20-20
    with sqlite3.connect(s.database) as db:
        table = 'ecs_metric_pending' if failure=='staging' else 'ecs_metric_checkpoints'
        db.execute(f"CREATE TRIGGER fail_stage BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'failed metric staging'); END")
        db.execute('UPDATE ecs_metric_checkpoints SET slot=?', (previous,))
    until(lambda: 'failed metric staging' in s.database.with_name('server.log').read_text(), timeout=35)
    assert checkpoint(s.database)==previous and pending(s.database)==0 and samples(s.cd)==before
    with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER fail_stage')
    until(lambda: checkpoint(s.database)>previous, timeout=35); freeze(s)
    until(lambda: pending(s.database)==0)
    assert len(samples(s.cd))==len(before)+2


def test_slow_delivery_does_not_block_updates_or_deletion(measured, services):
    s = measured
    with delayed(s, services, 'cloudwatch') as (entered, release, calls):
        measure(s); assert entered.wait(5)
        started = time.monotonic()
        s.api.update_service(cluster='app', service='web', healthCheckGracePeriodSeconds=7)
        s.api.delete_service(cluster='app', service='web', force=True)
        settled(s.api, inactive=True); empty(s.owner)
        assert time.monotonic()-started<4
        assert pending(s.database)==0
        with sqlite3.connect(s.database) as db:
            assert db.execute('SELECT count(*) FROM ecs_metric_checkpoints').fetchone()[0]==0
        release.set()
    # Reusing the name establishes a fresh lifetime without a sampling checkpoint.
    s.api.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=0)
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT slot,owner FROM ecs_metric_checkpoints').fetchone()==(-1,'remote')


def test_remote_owner_survives_added_cloudwatch_and_removed_discovery(measured, services):
    s = measured
    binary = os.environ['AWS_MOCK_ECS_METRICS_FULL_BINARY']
    def restart(discovery):
        s.process.terminate(); s.process.wait(timeout=20)
        command = [binary, '--bind', s.endpoint.removeprefix('http://'), '--data', str(s.database)]
        if discovery: command += ['--service-endpoints', str(s.root/'endpoints.json')]
        with s.database.with_name('server.log').open('a') as output:
            s.process = subprocess.Popen(command, stdout=output, stderr=output)
        def ready():
            assert s.process.poll() is None
            try: return requests.get(s.endpoint+'/health', timeout=1).status_code==200
            except requests.ConnectionError: return False
        until(ready)
        settled(s.api)
    before = len(samples(s.cd))
    restart(True)
    measure(s); until(lambda: pending(s.database)==0)
    assert len(samples(s.cd))==before+2
    restart(False)
    measure(s); assert pending(s.database)==1
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT owner FROM ecs_metric_checkpoints').fetchone()[0]=='remote'
        assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]==0
        db.execute('UPDATE ecs_metric_pending SET slot=0')
    until(lambda: pending(s.database)==0)
    measure(s); assert pending(s.database)==1
    s.process.terminate(); s.process.wait(timeout=20)
    s.process, _, _ = services('ecs')
    until(lambda: pending(s.database)==0)
    assert len(samples(s.cd))==before+4
    assert running(s.api)[0]['containers'][0]['runtimeId']==s.native


def test_creation_binding_failure_leaves_no_service_or_deployment(measured):
    s = measured
    with sqlite3.connect(s.database) as db:
        before = db.execute('SELECT count(*) FROM ecs_service_deployments').fetchone()[0]
        db.execute("CREATE TRIGGER fail_owner BEFORE INSERT ON ecs_metric_checkpoints WHEN NEW.slot=-1 BEGIN SELECT RAISE(ABORT,'failed metric owner'); END")
    request = dict(cluster='app', serviceName='second', taskDefinition='app', desiredCount=0)
    with pytest.raises(ClientError) as error: s.api.create_service(**request)
    assert error.value.response['Error']['Code']=='InternalError'
    assert len(s.api.list_services(cluster='app')['serviceArns'])==1
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT count(*) FROM ecs_service_deployments').fetchone()[0]==before
        assert db.execute('SELECT count(*) FROM ecs_metric_checkpoints').fetchone()[0]==1
        db.execute('DROP TRIGGER fail_owner')
    arn = s.api.create_service(**request)['service']['serviceArn']
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT slot,owner FROM ecs_metric_checkpoints WHERE service=?', (arn,)).fetchone()==(-1,'remote')
