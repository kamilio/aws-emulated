"""Workflow logs delivered to independent Logs, including encrypted destinations."""
import json
import os
import sqlite3
import time

import pytest

from test_stepfunctions_discovered_events import status_services
from test_stepfunctions_logging import client, machine, start, finished, logs_client, group, config, read, logged, pending, until
from test_sns import client as service
from test_service_discovery import publish


def drained(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM stepfunctions_log_events').fetchone()==(0,)


def stop(process):
    process.kill();process.wait(timeout=10)


@pytest.mark.parametrize('kind',['STANDARD','EXPRESS'])
def test_default_and_explicit_logs_with_independent_databases(status_services,kind):
    _,endpoint,target_db=status_services('logs');logs=logs_client(endpoint)
    _,endpoint,database=status_services('states');api=client(endpoint)
    for automatic in [True,False]:
        name='default' if automatic else 'explicit'
        settings={} if automatic else {'loggingConfiguration':config(group(logs,'explicit'))}
        created=machine(api,name=name,type=kind,publish=True,**settings)
        execution=start(api,created['stateMachineVersionArn'],{'secret':'payload'})
        if kind=='STANDARD': finished(api,execution)
        name='/aws/vendedlogs/states/default' if automatic else 'explicit'
        rows=logged(logs,name,execution)
        assert [v['id'] for v in rows]==['1','2','3','4']
        assert ('payload' in json.dumps(rows))== (not automatic)
    until(lambda:drained(database))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT DISTINCT remote FROM stepfunctions_execution_logs').fetchall()==[(1,)]
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'logs_%'").fetchall()
    with sqlite3.connect(target_db) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'stepfunctions_%'").fetchall()


def test_outage_discovery_removal_restart_and_deleted_machine_retain_logs(status_services,tmp_path):
    remote,endpoint,_=status_services('logs');logs=logs_client(endpoint)
    source,endpoint,database=status_services('states');api=client(endpoint)
    arn=machine(api,loggingConfiguration=config(group(logs)))['stateMachineArn']
    stop(remote)
    execution=start(api,arn,{'saved':'across restarts'});finished(api,execution)
    until(lambda:pending(database))
    with sqlite3.connect(database) as db:
        saved=[json.loads(row[0]) for row in db.execute('SELECT message FROM stepfunctions_log_events ORDER BY id')]
    assert len(saved)==4
    api.delete_state_machine(stateMachineArn=arn);stop(source)
    source,_,_=status_services('states',discovery=False);status_services('logs')
    time.sleep(.3);assert read(logs,'workflow-logs')==[]
    assert not drained(database)
    stop(source);status_services('states')
    assert logged(logs,'workflow-logs',execution)==saved
    until(lambda:drained(database))
    publish(tmp_path,{})
    arn=machine(api,name='missing-discovery')['stateMachineArn']
    execution=start(api,arn);finished(api,execution)
    until(lambda:pending(database));publish(tmp_path,status_services.endpoints)
    assert logged(logs,'/aws/vendedlogs/states/missing-discovery',execution)


def test_ack_replay_preserves_event_identity_and_other_workflows_progress(status_services):
    _,endpoint,_=status_services('logs');logs=logs_client(endpoint)
    source,endpoint,database=status_services('states');api=client(endpoint)
    arn=machine(api)['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_log_ack BEFORE DELETE ON stepfunctions_log_events WHEN OLD.execution LIKE '%:held' BEGIN SELECT RAISE(ABORT,'ack failure'); END")
    held=start(api,arn,name='held');finished(api,held)
    initial=logged(logs,'/aws/vendedlogs/states/workflow',held)
    until(lambda:pending(database))
    other=start(api,arn,name='other');finished(api,other)
    logged(logs,'/aws/vendedlogs/states/workflow',other)
    stop(source)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_log_ack')
    status_services('states');until(lambda:drained(database))
    rows=read(logs,'/aws/vendedlogs/states/workflow',held)
    assert len(rows)>len(initial)
    originals={v['id']:v for v in initial}
    assert all(originals[v['id']]==v for v in rows)


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_preserve_destination_binding(status_services,initial_local):
    combined=os.environ.get('AWS_MOCK_WORKFLOW_LOGS_FULL_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_WORKFLOW_LOGS_FULL_BINARY')
    _,endpoint,_=status_services('logs');remote=logs_client(endpoint)
    source,endpoint,database=status_services('states',binary=combined if initial_local else None)
    api=client(endpoint);destination=logs_client(endpoint) if initial_local else remote
    name='/aws/vendedlogs/states/workflow'
    arn=machine(api,{'Wait':{'Type':'Wait','Seconds':3,'End':True}})['stateMachineArn']
    execution=start(api,arn)
    until(lambda:read(destination,name,execution));stop(source)
    source,_,_=status_services('states',binary=None if initial_local else combined)
    finished(api,execution)
    if initial_local:
        time.sleep(.3);assert read(remote,name)==[] and not drained(database)
        stop(source);status_services('states',binary=combined)
    rows=logged(destination,name,execution)
    assert len(rows)==4
    until(lambda:drained(database))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT remote FROM stepfunctions_execution_logs WHERE execution=?',(execution,)).fetchone()==(int(not initial_local),)


def test_upgrade_preserves_old_off_machines_and_execution_history(status_services):
    legacy=os.environ.get('AWS_MOCK_LEGACY_STATES_BINARY')
    if not legacy: pytest.skip('Set AWS_MOCK_LEGACY_STATES_BINARY')
    _,endpoint,_=status_services('logs');logs=logs_client(endpoint)
    source,endpoint,_=status_services('states',binary=legacy);api=client(endpoint)
    created=machine(api,publish=True);arn=created['stateMachineArn']
    old=start(api,arn);finished(api,old)
    history=api.get_execution_history(executionArn=old)['events']
    stop(source);_,_,database=status_services('states')
    assert api.get_execution_history(executionArn=old)['events']==history
    for reference in [arn,created['stateMachineVersionArn']]:
        execution=start(api,reference);finished(api,execution)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_execution_logs').fetchone()==(0,)
    assert logs.describe_log_groups()['logGroups']==[]
    api.update_state_machine(stateMachineArn=arn,loggingConfiguration=config(group(logs)))
    execution=start(api,arn);finished(api,execution)
    logged(logs,'workflow-logs',execution)


@pytest.mark.parametrize('local_logs',[False,True])
def test_kms_destination_outage_retries_without_stopping_workflow(status_services,local_logs):
    combined=os.environ.get('AWS_MOCK_WORKFLOW_LOGS_FULL_BINARY')
    if local_logs and not combined: pytest.skip('Set AWS_MOCK_WORKFLOW_LOGS_FULL_BINARY')
    kp,endpoint,_=status_services('kms');kms=service(endpoint,'kms')
    if not local_logs: _,endpoint,target_db=status_services('logs');logs=logs_client(endpoint)
    _,endpoint,database=status_services('states',binary=combined if local_logs else None);api=client(endpoint)
    if local_logs: logs=logs_client(endpoint);target_db=database
    key=kms.create_key()['KeyMetadata']['Arn']
    logs.create_log_group(logGroupName='encrypted',kmsKeyId=key)
    destination=logs.describe_log_groups()['logGroups'][0]['arn']
    arn=machine(api,loggingConfiguration=config(destination))['stateMachineArn']
    stop(kp)
    execution=start(api,arn,{'sensitive':'encrypted destination'});finished(api,execution)
    until(lambda:pending(database))
    with sqlite3.connect(target_db) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()==(0,)
    status_services('kms')
    rows=logged(logs,'encrypted',execution)
    assert json.loads(rows[0]['details']['input'])=={'sensitive':'encrypted destination'}
    until(lambda:drained(database))
    with sqlite3.connect(target_db) as db:
        records=db.execute('SELECT message,kms_key,kms_remote,ciphertext FROM logs_events').fetchall()
        assert len(records)==4 and all(v[:3]==('',key,1) and v[3].startswith(b'AMK2') for v in records)
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()


def test_clock_rollback_splits_log_batches_across_twenty_four_hours(status_services):
    _,endpoint,_=status_services('logs');logs=logs_client(endpoint)
    source,endpoint,database=status_services('states',discovery=False);api=client(endpoint)
    execution=start(api,machine(api)['stateMachineArn']);finished(api,execution)
    stop(source)
    # All records remain within the destination's 14-day ingestion window,
    # but capture order spans a backward clock jump and then a forward jump.
    now=int(time.time()*1000)-10000
    stamps=[now,now-2*86400000,now-86400000,now]
    with sqlite3.connect(database) as db:
        ids=[r[0] for r in db.execute('SELECT id FROM stepfunctions_log_events ORDER BY id')]
        assert len(ids)==4
        for identifier,stamp in zip(ids,stamps):
            db.execute('UPDATE stepfunctions_log_events SET timestamp=?,message=json_set(message,\'$.event_timestamp\',?) WHERE id=?',(stamp,str(stamp),identifier))
    status_services('states');until(lambda:drained(database))
    rows=read(logs,'/aws/vendedlogs/states/workflow',execution)
    assert len(rows)==4 and sorted(int(v['event_timestamp']) for v in rows)==sorted(stamps)


@pytest.mark.parametrize('account,region',[('111111111111','eu-west-1'),('222222222222','cn-north-1'),('333333333333','us-gov-west-1')])
def test_log_delivery_preserves_account_region_partition(status_services,account,region):
    _,le,_=status_services('logs');_,se,_=status_services('states')
    api=client(se,account=account,region=region);logs=service(le,'logs',account=account,region=region)
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    arn=api.create_state_machine(name='scoped',roleArn=f'arn:{partition}:iam::{account}:role/workflows',
        definition=json.dumps({'StartAt':'Done','States':{'Done':{'Type':'Pass','End':True}}}),
        loggingConfiguration=config(group(logs)))['stateMachineArn']
    execution=start(api,arn);finished(api,execution)
    rows=logged(logs,'workflow-logs',execution)
    assert all(v['execution_arn'].startswith(f'arn:{partition}:states:{region}:{account}:') for v in rows)
    assert logs_client(le).describe_log_groups()['logGroups']==[]


def test_slow_logs_endpoint_does_not_hold_workflow_database_or_execution_worker(status_services,tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    entered=threading.Event();release=threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_POST(self):
            self.rfile.read(int(self.headers['Content-Length']));entered.set();release.wait(10)
            body=b'{}';self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers()
            try: self.wfile.write(body)
            except BrokenPipeError: pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        _,endpoint,_=status_services('states');api=client(endpoint)
        publish(tmp_path,{'states':endpoint,'logs':f'http://127.0.0.1:{server.server_port}'})
        execution=start(api,machine(api,{'Wait':{'Type':'Wait','Seconds':1,'End':True}})['stateMachineArn'])
        assert entered.wait(3)
        finished(api,execution,timeout=2)
        assert api.list_state_machines()['stateMachines']
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
