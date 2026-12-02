"""Status events across separately compiled Step Functions, EventBridge and SQS."""
import copy
import json
import os
import sqlite3
import subprocess
import time

import pytest
import requests

from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_eventbridge import status_target, status_events, executions
from test_eventbridge import client as events, rule, event
from test_sns import client as service, messages
from test_service_discovery import publish


def until(check, timeout=15):
    deadline = time.monotonic()+timeout
    while time.monotonic()<deadline:
        value = check()
        if value: return value
        time.sleep(.05)
    raise AssertionError('Status event delivery did not settle')


@pytest.fixture
def status_services(tmp_path):
    processes = []; endpoints = {}
    def launch(name, discovery=True, binary=None):
        supplied = binary is not None
        binary = binary or os.environ.get('AWS_MOCK_'+name.upper()+'_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_'+name.upper()+'_BINARY')
        directory = tmp_path/name; directory.mkdir(exist_ok=True)
        announcement = directory/'endpoint.json'
        command = [binary, '--bind','127.0.0.1:0','--data',str(directory/'state.sqlite'), '--endpoint-file',str(announcement)]
        if discovery: command += ['--service-endpoints',str(tmp_path/'endpoints.json')]
        with (directory/'server.log').open('a') as log: process = subprocess.Popen(command,stdout=log,stderr=log)
        processes.append(process)
        def ready():
            assert process.poll() is None, (directory/'server.log').read_text()
            if announcement.exists():
                data=json.loads(announcement.read_text())
                if data['pid']==process.pid: return data['services']
        found=until(ready)
        assert name in found, found
        if not supplied: assert set(found)=={name}, found
        endpoints[name]=found[name]; publish(tmp_path,endpoints)
        return process, found[name], directory/'state.sqlite'
    launch.endpoints=endpoints
    yield launch
    for process in reversed(processes):
        if process.poll() is None:
            process.terminate()
            try: process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill();process.wait(timeout=5);raise


def stack(services):
    _,qurl,_=services('sqs'); remote,url,_=services('events'); source,surl,database=services('states')
    return source,remote,client(surl),events(url),service(qurl,'sqs'),database


def pending(database, failed=False):
    with sqlite3.connect(database) as db:
        rows=db.execute('SELECT id,document,attempts FROM stepfunctions_events ORDER BY id').fetchall()
    return rows if rows and (not failed or any(row[2]>0 for row in rows)) else None


def drained(database):
    with sqlite3.connect(database) as db: return db.execute('SELECT count(*) FROM stepfunctions_events').fetchone()[0]==0


def test_independent_round_trip_versions_aliases_and_status_payloads(status_services):
    _,_,api,ev,sqs,database=stack(status_services)
    url=status_target(ev,sqs)
    created=machine(api,publish=True); arn=created['stateMachineArn']; version=created['stateMachineVersionArn']
    alias=api.create_state_machine_alias(name='live',routingConfiguration=[{'stateMachineVersionArn':version,'weight':100}])['stateMachineAliasArn']
    rule(ev,pattern={'source':['application']})
    assert ev.put_targets(Rule='orders',Targets=[{'Id':'workflow','Arn':alias,'RoleArn':'arn:aws:iam::000000000000:role/events','InputPath':'$.detail'}])['FailedEntryCount']==0
    event(ev,detail={'order':7})
    execution=executions(api,arn)[0]['executionArn']; result=finished(api,execution)
    received=status_events(sqs,url,2)
    assert [v['detail']['status'] for v in received]==['RUNNING','SUCCEEDED']
    assert len({v['id'] for v in received})==2
    for value in received:
        assert value['source']=='aws.states' and value['resources']==[execution]
        assert value['account']=='000000000000' and value['region']=='us-east-1'
        assert value['detail']['stateMachineAliasArn']==alias and value['detail']['stateMachineVersionArn']==version
        assert value['detail']['startDate']==round(result['startDate'].timestamp()*1000)
        assert json.loads(value['detail']['input'])=={'order':7}
    assert json.loads(received[-1]['detail']['output'])=={'order':7}
    express=machine(api,name='express',type='EXPRESS')['stateMachineArn']; start(api,express)
    until(lambda:drained(database))
    assert messages(sqs,url,wait=1)==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT event_remote FROM stepfunctions_executions WHERE arn=?',(execution,)).fetchone()==(1,)
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'eventbridge_%' OR name='messages'").fetchall()


def test_outage_restart_discovery_removal_and_machine_deletion_retain_events(status_services):
    source,remote,api,ev,sqs,database=stack(status_services); url=status_target(ev,sqs)
    remote.kill(); remote.wait(timeout=10)
    arn=machine(api)['stateMachineArn']; execution=start(api,arn,{'persisted':True}); finished(api,execution)
    saved=[json.loads(v[1]) for v in until(lambda:pending(database,True))]
    assert len(saved)==2
    api.delete_state_machine(stateMachineArn=arn)
    source.kill();source.wait(timeout=10);source,_,_=status_services('states',discovery=False)
    status_services('events');time.sleep(.3)
    assert messages(sqs,url,wait=1)==[]
    source.kill();source.wait(timeout=10);status_services('states')
    assert status_events(sqs,url,2)==saved
    until(lambda:drained(database))


def test_destination_failure_rolls_back_admission_and_does_not_stop_executions(status_services):
    _,_,api,ev,sqs,database=stack(status_services);url=status_target(ev,sqs)
    target_db=database.parent.parent/'events/state.sqlite'
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER reject_status BEFORE INSERT ON eventbridge_deliveries BEGIN SELECT RAISE(ABORT,'rejected status admission'); END")
    arn=machine(api)['stateMachineArn']; execution=start(api,arn);finished(api,execution)
    saved=[json.loads(v[1]) for v in until(lambda:pending(database,True))]
    with sqlite3.connect(target_db) as db:
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()==(0,)
        db.execute('DROP TRIGGER reject_status')
    assert status_events(sqs,url,2)==saved
    until(lambda:drained(database))


def test_lost_ack_replays_original_id_without_overtaking_and_other_workflows_progress(status_services):
    source,_,api,ev,sqs,database=stack(status_services);url=status_target(ev,sqs)
    arn=machine(api)['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_ack BEFORE DELETE ON stepfunctions_events WHEN json_extract(OLD.document,'$.detail.name')='held' BEGIN SELECT RAISE(ABORT,'lost source acknowledgement'); END")
    execution=start(api,arn,{'immutable':True},name='held');finished(api,execution)
    until(lambda:pending(database,True))
    initial=[json.loads(v['Body']) for v in messages(sqs,url,wait=1)]
    assert initial
    first=initial[0]
    assert first['detail']['status']=='RUNNING' and all(v==first for v in initial)
    other=start(api,arn,name='other');finished(api,other)
    seen=[]
    deadline=time.monotonic()+10
    while time.monotonic()<deadline and not any(v['detail']['executionArn']==other and v['detail']['status']=='SUCCEEDED' for v in seen):
        seen.extend(json.loads(v['Body']) for v in messages(sqs,url,wait=1))
    assert any(v['detail']['executionArn']==other and v['detail']['status']=='SUCCEEDED' for v in seen)
    assert all(v==first for v in seen if v['detail']['executionArn']==execution)
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_ack')
    messages(sqs,url,wait=1)  # Drain accepted replays before restarting the source.
    status_services('states')
    received=status_events(sqs,url,2,timeout=15)
    assert received[0]==first and received[1]['detail']['status']=='SUCCEEDED'
    assert received[1]['detail']['executionArn']==execution
    until(lambda:drained(database))


@pytest.mark.parametrize('account,region',[('111111111111','eu-west-1'),('222222222222','cn-north-1'),('333333333333','us-gov-west-1')])
def test_account_region_partition_and_default_bus_scope(status_services,account,region):
    _,_,api,ev,sqs,_=stack(status_services);local=status_target(ev,sqs)
    other=client(api.meta.endpoint_url,account=account,region=region)
    other_ev=events(ev.meta.endpoint_url,account=account,region=region)
    other_sqs=service(sqs.meta.endpoint_url,'sqs',account=account,region=region)
    foreign=status_target(other_ev,other_sqs)
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    arn=other.create_state_machine(name='workflow',roleArn=f'arn:{partition}:iam::{account}:role/workflows',definition=json.dumps({'StartAt':'Done','States':{'Done':{'Type':'Pass','End':True}}}))['stateMachineArn']
    execution=start(other,arn);finished(other,execution)
    received=status_events(other_sqs,foreign,2)
    assert all(v['account']==account and v['region']==region and v['resources']==[execution] for v in received)
    assert messages(sqs,local,wait=1)==[]


def test_service_ingress_validates_envelope_and_public_api_rejects_reserved_source(status_services):
    _,_,api,ev,sqs,_=stack(status_services);url=status_target(ev,sqs)
    execution=start(api,machine(api)['stateMachineArn']);finished(api,execution)
    original=status_events(sqs,url,2)[0]
    response=ev.put_events(Entries=[{'Source':'aws.states','DetailType':original['detail-type'],'Detail':json.dumps(original['detail'])}])
    assert response['FailedEntryCount']==1 and response['Entries'][0]['ErrorCode']=='NotAuthorizedForSourceException'
    def raw(value):
        return requests.post(ev.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedEvents.PutStepFunctionsEvent'},json=value,timeout=5)
    for key,value in [('source','aws.s3'),('account','111111111111'),('region','eu-west-1'),('id','invalid'),('time','not-a-date'),('resources',[]),('version','1')]:
        document=copy.deepcopy(original);document[key]=value
        assert raw(document).status_code==400
    for key,value in [('executionArn',execution.replace(':execution:',':express:')),('stateMachineArn',original['detail']['stateMachineArn']+':1'),('status','INVALID'),('startDate','today')]:
        document=copy.deepcopy(original);document['detail'][key]=value
        assert raw(document).status_code==400
    assert messages(sqs,url,wait=1)==[]


def test_slow_eventbridge_does_not_hold_source_lock_or_delay_execution(status_services,tmp_path):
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
        publish(tmp_path,{'states':endpoint,'events':f'http://127.0.0.1:{server.server_port}'})
        execution=start(api,machine(api,{'Wait':{'Type':'Wait','Seconds':1,'End':True}})['stateMachineArn'])
        assert entered.wait(3)
        finished(api,execution,timeout=2)
        assert api.list_state_machines()['stateMachines']
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)


def test_adding_and_removing_modules_preserves_execution_event_authority(status_services):
    combined=os.environ.get('AWS_MOCK_STATUS_COMBINED_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_STATUS_COMBINED_BINARY')
    source,remote,api,ev,sqs,database=stack(status_services);url=status_target(ev,sqs)
    remote.kill();remote.wait(timeout=10)
    arn=machine(api)['stateMachineArn'];execution=start(api,arn,name='remote');finished(api,execution)
    saved=[json.loads(v[1]) for v in until(lambda:pending(database,True))]
    source.kill();source.wait(timeout=10);source,endpoint,_=status_services('states',binary=combined)
    time.sleep(.3)
    assert [json.loads(v[1]) for v in pending(database)]==saved
    status_services('events')
    assert status_events(sqs,url,2)==saved
    local_ev,local_sqs=events(endpoint),service(endpoint,'sqs')
    local=status_target(local_ev,local_sqs)
    waiting=machine(api,{'Wait':{'Type':'Wait','Seconds':60,'End':True}},name='waiting')['stateMachineArn']
    held=start(api,waiting,name='held');assert status_events(local_sqs,local,1)[0]['detail']['status']=='RUNNING'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_local BEFORE DELETE ON stepfunctions_events BEGIN SELECT RAISE(ABORT,'hold first local handoff'); END")
    failed_handoff=start(api,arn,name='local-first');finished(api,failed_handoff)

    source.kill();source.wait(timeout=10);source,_,_=status_services('states')
    api.stop_execution(executionArn=held)
    time.sleep(.3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT event_remote FROM stepfunctions_executions WHERE arn=?',(held,)).fetchone()==(0,)
    assert messages(sqs,url,wait=1)==[] and pending(database)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT event_remote FROM stepfunctions_executions WHERE arn=?',(failed_handoff,)).fetchone()==(0,)
        db.execute('DROP TRIGGER hold_local')
    source.kill();source.wait(timeout=10);status_services('states',binary=combined)
    received=status_events(local_sqs,local,3)
    assert [v['detail']['status'] for v in received]==['RUNNING','SUCCEEDED','ABORTED']
    assert [v['detail']['name'] for v in received]==['local-first','local-first','held']
    assert messages(sqs,url,wait=1)==[]


def test_legacy_execution_events_keep_local_authority_after_upgrade(status_services):
    legacy=os.environ.get('AWS_MOCK_LEGACY_STATES_BINARY');combined=os.environ.get('AWS_MOCK_STATUS_COMBINED_BINARY')
    if not legacy or not combined: pytest.skip('Requires legacy and combined Step Functions binaries')
    _,qurl,_=status_services('sqs');_,eurl,_=status_services('events')
    ev,sqs=events(eurl),service(qurl,'sqs');url=status_target(ev,sqs)
    source,endpoint,database=status_services('states',binary=legacy,discovery=False);api=client(endpoint)
    with sqlite3.connect(database) as db:
        assert not any(row[1]=='event_remote' for row in db.execute("PRAGMA table_info('stepfunctions_executions')"))
        db.execute("CREATE TRIGGER hold_legacy BEFORE DELETE ON stepfunctions_events BEGIN SELECT RAISE(ABORT,'hold old events'); END")
    execution=start(api,machine(api)['stateMachineArn']);finished(api,execution)
    with sqlite3.connect(database) as db:
        saved=[json.loads(v[0]) for v in db.execute('SELECT document FROM stepfunctions_events ORDER BY id')]
    source.kill();source.wait(timeout=10);source,_,_=status_services('states')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT event_remote FROM stepfunctions_executions WHERE arn=?',(execution,)).fetchone()==(0,)
    assert messages(sqs,url,wait=1)==[]
    source.kill();source.wait(timeout=10);status_services('states',binary=combined)
    local_sqs=service(endpoint,'sqs');local=status_target(events(endpoint),local_sqs)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER hold_legacy')
    assert status_events(local_sqs,local,2)==saved
    assert messages(sqs,url,wait=1)==[]


def test_binding_failure_cannot_publish_an_uncommitted_destination(status_services):
    _,_,api,ev,sqs,database=stack(status_services);url=status_target(ev,sqs)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_binding BEFORE UPDATE OF event_remote ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'binding failed'); END")
    execution=start(api,machine(api)['stateMachineArn']);finished(api,execution)
    assert messages(sqs,url,wait=1)==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT event_remote FROM stepfunctions_executions WHERE arn=?',(execution,)).fetchone()==(None,)
        assert db.execute('SELECT count(*) FROM stepfunctions_events').fetchone()==(2,)
        db.execute('DROP TRIGGER fail_binding')
    assert [v['detail']['status'] for v in status_events(sqs,url,2)]==['RUNNING','SUCCEEDED']


def test_terminal_statuses_and_large_payload_flags_survive_remote_handoff(status_services):
    _,_,api,ev,sqs,_=stack(status_services)
    url=status_target(ev,sqs,pattern={'source':['aws.states'],'detail':{'status':['FAILED','ABORTED','TIMED_OUT','SUCCEEDED']}})
    failed=machine(api,{'Fail':{'Type':'Fail','Error':'Rejected','Cause':'bad order 界'}},name='failed')['stateMachineArn']
    execution=start(api,failed);finished(api,execution,'FAILED')
    waiting=machine(api,{'Wait':{'Type':'Wait','Seconds':60,'End':True}},name='waiting')['stateMachineArn']
    aborted=start(api,waiting);api.stop_execution(executionArn=aborted,error='Cancelled',cause='user stopped')
    definition={'StartAt':'Wait','TimeoutSeconds':1,'States':{'Wait':{'Type':'Wait','Seconds':60,'End':True}}}
    timed=api.create_state_machine(name='timed',definition=json.dumps(definition),roleArn='arn:aws:iam::000000000000:role/workflows')['stateMachineArn']
    execution=start(api,timed);finished(api,execution,'TIMED_OUT')
    value='"'*70000
    execution=start(api,machine(api)['stateMachineArn'],value);result=finished(api,execution)
    received={v['detail']['status']:v['detail'] for v in status_events(sqs,url,4)}
    assert received['FAILED']['error']=='Rejected' and received['FAILED']['cause']=='bad order 界'
    assert received['ABORTED']['error']=='Cancelled' and received['ABORTED']['cause']=='user stopped'
    assert received['TIMED_OUT']['error']=='States.Timeout'
    assert received['SUCCEEDED']['input'] is None and received['SUCCEEDED']['output'] is None
    assert received['SUCCEEDED']['inputDetails']=={'included':False} and received['SUCCEEDED']['outputDetails']=={'included':False}
    assert json.loads(result['input'])==json.loads(result['output'])==value
