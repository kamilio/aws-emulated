"""Scheduled cleanup executes installed processes without Docker or a guest VM."""
import json
import sqlite3
import sys
import time

import pytest

from test_scheduler import config, execution_role, wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine


@pytest.mark.parametrize("target", ["templated", "universal"])
def test_scheduled_cleanup_retries_committed_batch_after_restart(emulator, tmp_path, target):
    data = tmp_path / 'cleanup.sqlite'
    with sqlite3.connect(data) as db:
        db.executescript('''
            CREATE TABLE records(id INTEGER PRIMARY KEY, expires INTEGER);
            INSERT INTO records VALUES(1,99),(2,99),(3,99),(4,100),(5,101),(6,NULL);
            CREATE TABLE effects(id INTEGER PRIMARY KEY);
            CREATE TABLE batches(attempt INTEGER PRIMARY KEY, removed INTEGER NOT NULL);
        ''')
    script = tmp_path / 'cleanup.py'
    script.write_text('''import json, os, sqlite3, sys
with sqlite3.connect('cleanup.sqlite') as db:
    db.execute('BEGIN IMMEDIATE')
    rows = db.execute('SELECT id FROM records WHERE expires<=? ORDER BY expires,id LIMIT 2',
                      (int(os.environ['CUTOFF']),)).fetchall()
    db.executemany('INSERT INTO effects VALUES(?)', rows)
    db.executemany('DELETE FROM records WHERE id=?', rows)
    attempt = db.execute('SELECT coalesce(max(attempt),0)+1 FROM batches').fetchone()[0]
    db.execute('INSERT INTO batches VALUES(?,?)', (attempt,len(rows)))
print(json.dumps({'attempt':attempt,'removed':len(rows)}))
# The effect committed before this failure; a retry must resume the bounded job.
sys.exit(75 if attempt == 1 else 0)
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'cleanup:local': {
        'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path),
    }}))
    process, endpoint, database = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    ecs, scheduler, iam = [service(endpoint, name) for name in ['ecs', 'scheduler', 'iam']]
    api = client(endpoint)
    execution_role(endpoint)
    iam.create_role(RoleName='workflows', AssumeRolePolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow',
        'Principal':{'Service':'states.amazonaws.com'}, 'Action':'sts:AssumeRole'}],
    }))
    iam.put_role_policy(RoleName='workflows', PolicyName='cleanup', PolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow', 'Resource':'*',
        'Action':['ecs:RunTask','ecs:DescribeTasks','ecs:StopTask','ecs:TagResource','cloudwatch:PutMetricData']}],
    }))
    ecs.create_cluster(clusterName='cleanup')
    definition = ecs.register_task_definition(family='cleanup', networkMode='none',
        containerDefinitions=[{'name':'worker','image':'cleanup:local','memory':64,'stopTimeout':1}]
    )['taskDefinition']['taskDefinitionArn']
    arn = machine(api, {'Cleanup': {
        'Type':'Task', 'Resource':'arn:aws:states:::ecs:runTask.sync', 'TimeoutSeconds':60,
        'Parameters':{'Cluster':'cleanup', 'TaskDefinition':definition,
            'Overrides':{'ContainerOverrides':[{'Name':'worker',
                'Environment':[{'Name':'CUTOFF','Value.$':'$.cutoff'}]}]}},
        'Retry':[{'ErrorEquals':['States.TaskFailed'], 'IntervalSeconds':5, 'MaxAttempts':1}],
        'Next':'Report',
    }, 'Report': {
        'Type':'Task', 'Resource':'arn:aws:states:::aws-sdk:cloudwatch:putMetricData',
        'Parameters':{'Namespace':'Cleanup', 'MetricData':[{
            'MetricName':'Completed', 'Value':1, 'Unit':'Count', 'Timestamp.$':'$$.State.EnteredTime',
        }]},
        'ResultPath':None, 'End':True,
    }}, name='bounded-cleanup')['stateMachineArn']
    schedule = config('bounded-cleanup', target=arn)
    schedule['Target']['Input'] = json.dumps({'cutoff':'100'})
    if target == 'universal':
        schedule['Target']['Arn'] = 'arn:aws:scheduler:::aws-sdk:sfn:startExecution'
        schedule['Target']['Input'] = json.dumps({'StateMachineArn':arn, 'Input':schedule['Target']['Input']})
    scheduler.create_schedule(**schedule)
    execution = wait(lambda: api.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    wait(lambda: any(event['type']=='TaskFailed' for event in history(api, execution)))
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT * FROM batches').fetchall() == [(1,2)]
        assert db.execute('SELECT id FROM effects ORDER BY id').fetchall() == [(1,),(2,)]
    # Restart while the durable retry is waiting, after the failed task committed its work.
    process.kill(); process.wait(timeout=15); emulator()
    result = finished(api, execution, timeout=30)
    output = json.loads(result['output'])
    assert output['LastStatus'] == 'STOPPED' and output['Containers'][0]['ExitCode'] == 0
    events = history(api, execution)
    assert sum(event['type']=='TaskFailed' for event in events) == 1
    assert sum(event['type']=='TaskSubmitted' for event in events) == 2
    assert len(api.list_executions(stateMachineArn=arn)['executions']) == 1
    tasks = ecs.list_tasks(cluster='cleanup', desiredStatus='STOPPED')['taskArns']
    assert len(tasks) == 2
    from test_stepfunctions_integration_metrics import metrics, assert_counts
    from test_scheduler import records
    wait(lambda: not records(database, 'SELECT 1 FROM service_metric_pending LIMIT 1'))
    points = metrics(service(endpoint, 'cloudwatch'), 'arn:aws:states:::ecs:runTask.sync',
                     int(result['startDate'].timestamp()) - 60)
    assert_counts(points, 2, 2, 1, 1)
    assert sum(point['SampleCount'] for point in points['ServiceIntegrationRunTime']) == 2
    stopped = ecs.describe_tasks(cluster='cleanup', tasks=tasks)['tasks']
    assert sorted(task['containers'][0]['exitCode'] for task in stopped) == [0,75]
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT * FROM batches ORDER BY attempt').fetchall() == [(1,2),(2,2)]
        assert db.execute('SELECT id FROM effects ORDER BY id').fetchall() == [(1,),(2,),(3,),(4,)]
        assert db.execute('SELECT * FROM records ORDER BY id').fetchall() == [(5,101),(6,None)]
    assert ecs.list_tasks(cluster='cleanup')['taskArns'] == []
    now = int(time.time())
    points = service(endpoint, 'cloudwatch').get_metric_statistics(
        Namespace='Cleanup', MetricName='Completed', StartTime=now-120, EndTime=now+60,
        Period=60, Statistics=['Sum','SampleCount'])['Datapoints']
    assert len(points) == 1 and points[0]['Sum'] == points[0]['SampleCount'] == 1


@pytest.mark.parametrize('mode',['success','retry-runtime','init-failure'])
def test_temporary_cleanup_definition_with_native_configuration_dependency(emulator,tmp_path,mode):
    """Scheduled cleanup workflow with installed Python, dummy config and local HTTP.

    Native processes share task volumes through path-valued arguments/env.
    Read-only/user settings are retained metadata, not process isolation.
    """
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    from test_stepfunctions_test_state import call

    observations=[]
    class Dependency(BaseHTTPRequestHandler):
        def do_GET(self):
            observations.append(self.path)
            body=b'{"ready":true}'
            self.send_response(200);self.send_header('Content-Length',str(len(body)))
            self.end_headers();self.wfile.write(body)
        def log_message(self,*args):
            pass
    dependency=ThreadingHTTPServer(('127.0.0.1',0),Dependency)
    thread=Thread(target=dependency.serve_forever,daemon=True);thread.start()
    data=tmp_path/'owned-records.sqlite'
    with sqlite3.connect(data) as db:
        db.executescript('''CREATE TABLE records(id INTEGER PRIMARY KEY,expires INTEGER);
            INSERT INTO records VALUES(1,99),(2,99),(3,99),(4,100),(5,101),(6,NULL);
            CREATE TABLE effects(id INTEGER PRIMARY KEY);
            CREATE TABLE batches(attempt INTEGER PRIMARY KEY,removed INTEGER,configuration TEXT);
            CREATE TABLE initializations(id INTEGER PRIMARY KEY,configuration TEXT);''')
    initializer=tmp_path/'configuration.py'
    initializer.write_text('''import json,os,sqlite3,sys
from pathlib import Path
config=json.loads(os.environ['CLEANUP_CONFIG_JSON'])
assert os.environ['DUMMY_SETTING']=='local-only'
assert 'AWS_ACCESS_KEY_ID' not in os.environ and 'AWS_SECRET_ACCESS_KEY' not in os.environ
path=Path(sys.argv[1]);path.parent.mkdir(parents=True,exist_ok=True)
with sqlite3.connect(config['database']) as db:
    db.execute('INSERT INTO initializations(configuration) VALUES(?)',(str(path),))
if config['mode']=='init-failure':sys.exit(12)
path.write_text(json.dumps(config))
print('configuration-ready')
''')
    worker=tmp_path/'cleanup.py'
    worker.write_text('''import json,os,sqlite3,sys,urllib.request
from pathlib import Path
assert 'AWS_ACCESS_KEY_ID' not in os.environ and 'AWS_SECRET_ACCESS_KEY' not in os.environ
path=Path(os.environ['CLEANUP_CONFIG'])
config=json.loads(path.read_text())
with urllib.request.urlopen(config['dependency'],timeout=3) as response:
    assert json.load(response)=={'ready':True}
with sqlite3.connect(config['database']) as db:
    db.execute('BEGIN IMMEDIATE')
    rows=db.execute('SELECT id FROM records WHERE expires<=? ORDER BY expires,id LIMIT 2',(config['cutoff'],)).fetchall()
    db.executemany('INSERT INTO effects VALUES(?)',rows)
    db.executemany('DELETE FROM records WHERE id=?',rows)
    attempt=db.execute('SELECT coalesce(max(attempt),0)+1 FROM batches').fetchone()[0]
    db.execute('INSERT INTO batches VALUES(?,?,?)',(attempt,len(rows),str(path)))
print(json.dumps({'attempt':attempt,'removed':len(rows)}))
sys.exit(75 if config['mode']=='retry-runtime' and attempt==1 else 0)
''')
    images=tmp_path/'native-images.json'
    images.write_text(json.dumps({'cleanup:portable':{'entryPoint':[sys.executable],'workingDirectory':str(tmp_path)}}))
    try:
        _,endpoint,_=emulator('--ecs-local',str(images),'--docker','/nonexistent/docker')
        ecs,scheduler,iam,ec2=[service(endpoint,name) for name in ['ecs','scheduler','iam','ec2']]
        api=client(endpoint)
        execution_role(endpoint)
        iam.create_role(RoleName='workflows',AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'states.amazonaws.com'},'Action':'sts:AssumeRole'}]}))
        iam.put_role_policy(RoleName='workflows',PolicyName='cleanup',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Resource':'*','Action':['ecs:RunTask','ecs:DescribeTasks','ecs:StopTask','ecs:TagResource']}]}))
        vpc=ec2.create_vpc(CidrBlock='10.71.0.0/16')['Vpc']['VpcId']
        subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.71.1.0/24')['Subnet']['SubnetId']
        security=ec2.create_security_group(VpcId=vpc,GroupName='cleanup',Description='Local cleanup network')['GroupId']
        cluster=ecs.create_cluster(clusterName='temporary-cleanup')['cluster']['clusterArn']
        settings=json.dumps({'database':str(data),'cutoff':100,'mode':mode,'dependency':f'http://127.0.0.1:{dependency.server_port}/dependency'})
        definition=ecs.register_task_definition(family='temporary-cleanup',requiresCompatibilities=['FARGATE'],networkMode='awsvpc',cpu='256',memory='512',volumes=[{'name':'configuration'}],containerDefinitions=[
            # Deliberately reverse declaration order: dependency and exit checks
            # must resolve by container name, not by its position in the array.
            {'name':'runtime','image':'cleanup:portable','essential':True,'readonlyRootFilesystem':True,'user':'1000:1000','stopTimeout':30,
             'command':[str(worker)],'dependsOn':[{'containerName':'configuration','condition':'SUCCESS'}],
             'mountPoints':[{'sourceVolume':'configuration','containerPath':'/run/cleanup','readOnly':True}],
             'environment':[{'name':'CLEANUP_CONFIG','value':'/run/cleanup/config.json'}]},
            {'name':'configuration','image':'cleanup:portable','essential':False,'readonlyRootFilesystem':True,'user':'0','stopTimeout':30,
             'command':[str(initializer),'/run/cleanup/config.json'],
             'mountPoints':[{'sourceVolume':'configuration','containerPath':'/run/cleanup','readOnly':False}],
             'environment':[{'name':'CLEANUP_CONFIG_JSON','value':settings},{'name':'DUMMY_SETTING','value':'local-only'}]},
        ])['taskDefinition']
        assert definition['containerDefinitions'][0]['mountPoints'][0]['readOnly'] is True
        check={'Type':'Choice','QueryLanguage':'JSONata',
            'Choices':[{'Condition':"{% $count($states.input.Containers[Name = 'runtime' and ExitCode = 0]) = 1 %}",'Next':'Succeeded'}],
            'Default':'Failed'}
        states={
            'Run':{'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync','TimeoutSeconds':30,
                'Parameters':{'Cluster':cluster,'TaskDefinition':definition['taskDefinitionArn'],'LaunchType':'FARGATE','PlatformVersion':'1.4.0',
                    'NetworkConfiguration':{'AwsvpcConfiguration':{'Subnets':[subnet],'SecurityGroups':[security],'AssignPublicIp':'DISABLED'}}},
                # Production bounded FULL-jitter strategy, compressed for
                # the native regression instead of sleeping production minutes.
                'Retry':[{'ErrorEquals':['States.ALL'],'IntervalSeconds':1,'BackoffRate':2,'MaxAttempts':2,'MaxDelaySeconds':1,'JitterStrategy':'FULL'}],
                'Next':'CheckExitCode'},
            'CheckExitCode':check,'Succeeded':{'Type':'Succeed'},
            'Failed':{'Type':'Fail','Error':'CleanupFailed','Cause':'Cleanup runtime did not exit successfully; inspect cleanup-temporary logs.'},
        }
        arn=api.create_state_machine(name='temporary-cleanup',roleArn='arn:aws:iam::000000000000:role/workflows',type='STANDARD',definition=json.dumps({'StartAt':'Run','TimeoutSeconds':60,'States':states}))['stateMachineArn']
        scheduler.create_schedule(**config('temporary-cleanup',target=arn))
        execution=wait(lambda:api.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
        expected_attempts={'success':1,'retry-runtime':2,'init-failure':3}[mode]
        result=finished(api,execution,status='FAILED' if mode=='init-failure' else 'SUCCEEDED',timeout=30)
        events=history(api,execution)
        assert sum(e['type']=='TaskSubmitted' for e in events)==expected_attempts
        assert sum(e['type']=='TaskFailed' for e in events)==(3 if mode=='init-failure' else expected_attempts-1)
        if mode=='init-failure':
            assert result['error']=='States.TaskFailed'
            assert not any(e['type']=='ChoiceStateEntered' for e in events)
        else:
            output=json.loads(result['output'])
            assert output['LastStatus']=='STOPPED'
            assert next(c for c in output['Containers'] if c['Name']=='runtime')['ExitCode']==0
            assert any(e['type']=='ChoiceStateEntered' for e in events)
        stopped=ecs.list_tasks(cluster=cluster,desiredStatus='STOPPED')['taskArns']
        assert len(stopped)==expected_attempts and ecs.list_tasks(cluster=cluster)['taskArns']==[]
        tasks=ecs.describe_tasks(cluster=cluster,tasks=stopped)['tasks']
        assert all(t['launchType']=='FARGATE' for t in tasks)
        assert all(any(a['type']=='ElasticNetworkInterface' for a in t['attachments']) for t in tasks)
        with sqlite3.connect(data) as db:
            batches=db.execute('SELECT attempt,removed,configuration FROM batches ORDER BY attempt').fetchall()
            initializations=db.execute('SELECT configuration FROM initializations').fetchall()
            assert len(initializations)==expected_attempts
            assert len({v[0] for v in initializations})==expected_attempts
            assert len(batches)==len(observations)==(0 if mode=='init-failure' else expected_attempts)
            assert all(path in {v[0] for v in initializations} for _,_,path in batches)
            assert all(removed==2 for _,removed,_ in batches)
            assert db.execute('SELECT count(*) FROM effects').fetchone()[0]==len(batches)*2
            assert db.execute('SELECT id FROM records WHERE id>=5 ORDER BY id').fetchall()==[(5,),(6,)]
        if mode=='success':
            production_retry=states['Run']|{'Retry':[{'ErrorEquals':['States.ALL'],'IntervalSeconds':60,'BackoffRate':2,'MaxAttempts':2,'MaxDelaySeconds':120,'JitterStrategy':'FULL'}]}
            failure={'errorOutput':{'error':'States.TaskFailed','cause':'portable cleanup failure'}}
            for attempt,bound in [(0,60),(1,120)]:
                inspected=call(api,production_retry,mock=failure,stateConfiguration={'retrierRetryCount':attempt},inspectionLevel='DEBUG')
                assert inspected['status']=='RETRIABLE'
                assert 0<=inspected['inspectionData']['errorDetails']['retryBackoffIntervalSeconds']<=bound
            assert call(api,production_retry,mock=failure,stateConfiguration={'retrierRetryCount':2})['status']=='FAILED'
        # Choice remains defensive even when ECS returns missing runtime output.
        check_definition={'StartAt':'CheckExitCode','States':{k:v for k,v in states.items() if k!='Run'}}
        assert call(api,check_definition,{'Containers':[{'Name':'configuration','ExitCode':0}]},stateName='CheckExitCode')['nextState']=='Failed'
    finally:
        dependency.shutdown();dependency.server_close();thread.join(timeout=5)
