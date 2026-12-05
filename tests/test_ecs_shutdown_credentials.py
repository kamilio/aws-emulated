import os
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition
from test_ecs_credentials import api, endpoint_credentials, released_bridge, role, start, stored
from test_ecs_logs import events, until
from test_ecs_runtime import IMAGE, docker, runtime, wait
from test_logs import client as logs_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Requires Docker and an emulator host address reachable from containers')


@pytest.mark.parametrize('restart', [False, True], ids=['live', 'restart'])
def test_task_role_refresh_and_real_sdk_flush_work_until_native_shutdown_finishes(runtime, emulator, restart):
    process, endpoint, database, owner = start(runtime, emulator)
    ecs = client(endpoint); ecs.create_cluster(clusterName='app')
    role_arn = role(api(endpoint, 'iam'))
    api(endpoint, 'iam').put_role_policy(RoleName='task-app',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:GetQueueUrl','sqs:SendMessage'],'Resource':'arn:aws:sqs:us-east-1:000000000000:shutdown'}]}))
    sqs = api(endpoint, 'sqs'); queue = sqs.create_queue(QueueName='shutdown')['QueueUrl']
    logs = logs_client(endpoint); group = '/ecs/shutdown-role'; logs.create_log_group(logGroupName=group)
    code = '''import os,signal,sys,time
stopping=False
def stop(*args):
 global stopping
 if stopping:return
 stopping=True
 print('stopping',flush=True)
 while not os.path.exists('/flush'):time.sleep(.1)
 try:
  import boto3
  identity=boto3.client('sts').get_caller_identity()['Arn']
  sqs=boto3.client('sqs')
  queue=sqs.get_queue_url(QueueName='shutdown')['QueueUrl']
  sqs.send_message(QueueUrl=queue,MessageBody=identity)
  print('flushed',flush=True)
 except Exception as error:
  print(type(error).__name__,flush=True);sys.exit(42)
 sys.exit(0)
signal.signal(signal.SIGTERM,stop)
print('ready',flush=True)
while True:time.sleep(.1)
'''
    definition(ecs, taskRoleArn=role_arn, containerDefinitions=[{'name': 'app', 'image': IMAGE, 'memory': 128, 'stopTimeout': 30, 'entryPoint': ['python3', '-u', '-c'], 'command': [code], 'logConfiguration': {'logDriver': 'awslogs', 'options': {'awslogs-group': group, 'awslogs-region': 'us-east-1', 'awslogs-stream-prefix': 'shutdown'}}}])
    arn = ecs.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(ecs, arn, 'RUNNING'); native = task['containers'][0]['runtimeId']
    until(lambda: 'ready' in docker('logs', native))
    saved = stored(database, arn)
    original = endpoint_credentials(endpoint, saved).json()
    ecs.stop_task(cluster='app', task=arn)
    until(lambda: 'stopping' in docker('logs', native))
    if restart:
        process.kill(); process.wait(timeout=15); emulator()
    assert ecs.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'STOPPING'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?", [int(time.time()) + 200, original['AccessKeyId']])
    response = endpoint_credentials(endpoint, saved)
    assert response.status_code == 200
    refreshed = response.json()
    assert refreshed['AccessKeyId'] != original['AccessKeyId']
    identity = 'arn:aws:sts::000000000000:assumed-role/task-app/' + arn.rsplit('/', 1)[1]
    assert api(endpoint, 'sts', credentials=original).get_caller_identity()['Arn'] == identity
    docker('exec', native, 'touch', '/flush')
    stopped = wait(ecs, arn, 'STOPPED'); released_bridge(database, owner)
    assert stopped['containers'][0]['exitCode'] == 0
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == identity
    assert [v['message'].strip() for v in events(logs, group)] == ['ready', 'stopping', 'flushed']
    assert endpoint_credentials(endpoint, saved).status_code == 403
    for value in [original, refreshed]:
        with pytest.raises(ClientError): api(endpoint, 'sts', credentials=value).get_caller_identity()
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.SessionSourceArn')=? AND json_extract(document,'$.Status')!='Inactive'", [arn]).fetchone()[0] == 0
