"""STS owns task sessions across independent IAM, retries, refresh and release."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time
import uuid

import pytest
import requests

from test_discovered_logs import services
from test_discovered_credentials import api, error, ACCOUNT
from test_firehose_discovered_s3 import rows
from test_secretsmanager_discovered_writes import delayed_kms
from test_stepfunctions_discovered_events import status_services


def request(endpoint, action, data, *, account=ACCOUNT, region='us-east-1', code=None):
    with requests.Session() as http:
        http.trust_env = False
        response = http.post(endpoint, json=data, headers={
            'content-type':'application/x-amz-json-1.0',
            'x-amz-target':'AwsEmulatedSts.'+action,
            'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261202/{region}/sts/aws4_request',
        }, timeout=15)
    result = response.json()
    if code:
        assert response.status_code >= 400, result
        assert result['__type'].rsplit('#',1)[-1] == code, result
    else:
        assert response.status_code == 200, result
    return result


def task(region='us-east-1', account=ACCOUNT):
    partition = 'aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    return f'arn:{partition}:ecs:{region}:{account}:task/app/{uuid.uuid4().hex}'


def role(iam, name='task-role', principal=None):
    region = iam.meta.region_name
    principal = principal or ('ecs-tasks.amazonaws.com.cn' if region.startswith('cn-') else 'ecs-tasks.amazonaws.com')
    source = task(region).rsplit('/',1)[0]+'/*'
    policy = {'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':principal},'Action':'sts:AssumeRole',
        'Condition':{'StringEquals':{'aws:SourceAccount':ACCOUNT},'ArnLike':{'aws:SourceArn':source}}}]}
    return iam.create_role(RoleName=name, Path='/workloads/', AssumeRolePolicyDocument=json.dumps(policy),
        Tags=[{'Key':'application','Value':'local'}])['Role']


def setup(services, region='us-east-1'):
    owner, endpoint, iamdb = services('iam')
    iam = api('iam', endpoint, region=region)
    selected = role(iam)
    sts, endpoint, db = services('sts')
    return iam, selected, owner, sts, endpoint, db, iamdb


def admission(endpoint, selected, arn, **options):
    validated = request(endpoint, 'ValidateEcsTaskRole', {'RoleArn':selected['Arn'],'TaskArns':[arn]}, **options)
    assert validated == {'RoleId':selected['RoleId']}
    return {'RoleArn':selected['Arn'],'RoleId':validated['RoleId'],'TaskArn':arn}


def get(endpoint, data, **options):
    return request(endpoint, 'GetEcsTaskCredentials', data, **options)


def release(endpoint, arn, **options):
    return request(endpoint, 'ReleaseEcsTaskCredentials', {'TaskArn':arn}, **options)


@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_task_identity_refresh_restart_and_all_generation_revocation(services, region):
    iam, selected, owner, sts, endpoint, db, iamdb = setup(services, region)
    iam.put_role_policy(RoleName=selected['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':f"arn:{selected['Arn'].split(':')[1]}:sqs:{region}:{ACCOUNT}:task-messages"}]}))
    arn = task(region)
    data = admission(endpoint, selected, arn, region=region)
    assert rows(db,'SELECT id FROM local_credentials') == []
    first = get(endpoint, data, region=region)
    creds = first['Credentials']
    assert get(endpoint, data, region=region) == first
    identity = api('sts', endpoint, creds, region=region).get_caller_identity()
    assert identity['UserId'] == selected['RoleId']+':'+arn.rsplit('/',1)[1]
    assert identity['Arn'] == selected['Arn'].replace(':iam:',':sts:').replace('role/workloads/','assumed-role/')+'/'+arn.rsplit('/',1)[1]
    assert identity['Account'] == ACCOUNT
    session = json.loads(rows(db,'SELECT document FROM local_credentials')[0][0])
    assert session['PrincipalTags'] == {'application':'local'}
    assert session['SessionSourceArn'] == arn
    assert 21500 < session['Expiration']-time.time() <= 21600
    consumer, qurl, qdb = services('sqs')
    sqs = api('sqs',qurl,creds,region=region)
    queue = sqs.create_queue(QueueName='task-messages')['QueueUrl']
    sqs.send_message(QueueUrl=queue,MessageBody='real task credentials')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == 'real task credentials'
    owner.kill();owner.wait(timeout=10);sts.kill();sts.wait(timeout=10)
    services('iam');services('sts')
    assert get(endpoint,data,region=region) == first
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())+200,creds['AccessKeyId']])
    with ThreadPoolExecutor(8) as pool:
        refreshed = list(pool.map(lambda _:get(endpoint,data,region=region),range(16)))
    assert all(v == refreshed[0] for v in refreshed)
    second = refreshed[0]['Credentials']
    assert second['AccessKeyId'] != creds['AccessKeyId']
    assert api('sts',endpoint,creds,region=region).get_caller_identity()['UserId'] == identity['UserId']
    assert len(rows(db,'SELECT id FROM local_credentials')) == 2
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())-1,second['AccessKeyId']])
    error('ExpiredToken',api('sts',endpoint,second,region=region).get_caller_identity)
    third = get(endpoint,data,region=region)['Credentials']
    assert third['AccessKeyId'] not in [creds['AccessKeyId'],second['AccessKeyId']]
    assert rows(db,"SELECT name FROM sqlite_master WHERE name='iam_resources'") == []
    for database in [iamdb,qdb]:
        for path in [database,database.with_name(database.name+'-wal'),database.parent/'server.log']:
            if path.exists():
                for secret in [creds['SecretAccessKey'],creds['SessionToken'],second['SecretAccessKey']]:
                    assert secret.encode() not in path.read_bytes()
    release(endpoint,arn,region=region)
    release(endpoint,arn,region=region)
    get(endpoint,data,region=region,code='AccessDenied')
    for issued in [creds,second,third]:
        error('InvalidClientTokenId',api('sqs',qurl,issued,region=region).list_queues)
    assert rows(db,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'") == [(0,)]


def test_invalid_trust_and_scope_do_not_issue_or_bind(services):
    iam, selected, _, _, endpoint, db, _ = setup(services)
    wrong = role(iam,'wrong-trust','ec2.amazonaws.com')
    request(endpoint,'ValidateEcsTaskRole',{'RoleArn':wrong['Arn'],'TaskArns':[task()]},code='AccessDenied')
    get(endpoint,{'RoleArn':wrong['Arn'],'RoleId':wrong['RoleId'],'TaskArn':task()},code='AccessDenied')
    for source in [task(account='999999999999'),task(region='eu-west-1'),task().replace(':aws:',':aws-cn:'),task().replace('/app/','/other/'),task()+'/extra']:
        code = 'AccessDenied' if '/other/' in source else 'ValidationError'
        request(endpoint,'ValidateEcsTaskRole',{'RoleArn':selected['Arn'],'TaskArns':[task(),source]},code=code)
    for values in [[],[task() for _ in range(11)],[None]]:
        request(endpoint,'ValidateEcsTaskRole',{'RoleArn':selected['Arn'],'TaskArns':values},code='ValidationError')
    get(endpoint,{'RoleArn':selected['Arn'].replace(ACCOUNT,'999999999999'),'RoleId':selected['RoleId'],'TaskArn':task()},code='AccessDenied')
    for source in [task(account='999999999999'),task(region='eu-west-1')]:
        release(endpoint,source,code='ValidationError')
    assert rows(db,'SELECT * FROM sts_remote_roles') == []
    assert rows(db,'SELECT * FROM sts_ecs_credentials') == []
    assert rows(db,'SELECT * FROM local_credentials') == []


def test_issuer_commit_and_refresh_failures_are_atomic(services):
    _, selected, _, _, endpoint, db, _ = setup(services)
    data = {'RoleArn':selected['Arn'],'RoleId':selected['RoleId'],'TaskArn':task()}
    with sqlite3.connect(db) as sql:
        sql.execute("CREATE TRIGGER fail_acquire BEFORE INSERT ON sts_ecs_credentials BEGIN SELECT RAISE(FAIL,'receipt unavailable'); END")
    get(endpoint,data,code='InternalError')
    assert rows(db,'SELECT * FROM local_credentials') == []
    assert rows(db,'SELECT * FROM sts_remote_roles') == []
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER fail_acquire')
    original = get(endpoint,data)
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
        sql.execute("CREATE TRIGGER fail_refresh BEFORE UPDATE OF key ON sts_ecs_credentials BEGIN SELECT RAISE(FAIL,'refresh unavailable'); END")
    get(endpoint,data,code='InternalError')
    assert rows(db,'SELECT id FROM local_credentials') == [(original['Credentials']['AccessKeyId'],)]
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER fail_refresh')
    refreshed = get(endpoint,data)
    assert refreshed['Credentials']['AccessKeyId'] != original['Credentials']['AccessKeyId']
    with sqlite3.connect(db) as sql:
        sql.execute("CREATE TRIGGER fail_release BEFORE UPDATE ON local_credentials BEGIN SELECT RAISE(FAIL,'release unavailable'); END")
    release(endpoint,data['TaskArn'],code='InternalError')
    assert rows(db,'SELECT released FROM sts_ecs_credentials') == [(0,)]
    assert get(endpoint,data) == refreshed
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER fail_release')
    release(endpoint,data['TaskArn'])
    assert rows(db,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'") == [(0,)]


@pytest.mark.parametrize('issued',[False,True])
def test_release_overtakes_delayed_acquisition_and_survives_restart(services,tmp_path,issued):
    iam, selected, owner, sts, endpoint, db, _ = setup(services)
    data = admission(endpoint,selected,task())
    original = get(endpoint,data)['Credentials'] if issued else None
    if issued:
        with sqlite3.connect(db) as sql:
            sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
    with delayed_kms(services,tmp_path,iam.meta.endpoint_url,action='GetRole',service='iam') as (accepted,resume):
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(get,endpoint,data,code='AccessDenied')
            assert accepted.wait(10)
            began = time.monotonic()
            release(endpoint,data['TaskArn'])
            assert time.monotonic()-began < 2
            resume.set();pending.result(timeout=10)
    assert rows(db,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'") == [(0,)]
    sts.kill();sts.wait(timeout=10);services('sts')
    get(endpoint,data,code='AccessDenied')
    owner.kill();owner.wait(timeout=10)
    # Release must never depend on IAM availability or the role still existing.
    release(endpoint,data['TaskArn'])
    if original:error('InvalidClientTokenId',api('sts',endpoint,original).get_caller_identity)


def test_lost_response_replays_one_issuance_and_can_be_revoked(services,tmp_path):
    _, selected, _, _, endpoint, db, _ = setup(services)
    data = admission(endpoint,selected,task())
    with delayed_kms(services,tmp_path,endpoint,action='GetEcsTaskCredentials',service='sts') as (accepted,resume):
        proxy = json.loads((tmp_path/'endpoints.json').read_text())['services']['sts']
        with requests.Session() as http:
            http.trust_env = False
            with pytest.raises(requests.exceptions.ReadTimeout):
                http.post(proxy,json=data,headers={'content-type':'application/x-amz-json-1.0',
                    'x-amz-target':'AwsEmulatedSts.GetEcsTaskCredentials',
                    'authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261202/us-east-1/sts/aws4_request'},timeout=.2)
        assert accepted.wait(5)
        replay = get(endpoint,data)
        assert rows(db,'SELECT id FROM local_credentials') == [(replay['Credentials']['AccessKeyId'],)]
        release(endpoint,data['TaskArn'])
        resume.set()
    get(endpoint,data,code='AccessDenied')
    error('InvalidClientTokenId',api('sts',endpoint,replay['Credentials']).get_caller_identity)


def test_recreated_roles_and_changed_trust_cannot_issue_new_sessions(services):
    iam, selected, _, _, endpoint, db, _ = setup(services)
    data = admission(endpoint,selected,task())
    original = get(endpoint,data)['Credentials']
    iam.update_assume_role_policy(RoleName='task-role',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[]}))
    # Existing unexpired credentials retain their lifetime, like local ECS roles.
    assert get(endpoint,data)['Credentials'] == original
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
    get(endpoint,data,code='AccessDenied')
    iam.delete_role(RoleName='task-role')
    get(endpoint,data,code='AccessDenied')
    replacement = role(iam)
    assert replacement['RoleId'] != selected['RoleId']
    get(endpoint,data,code='AccessDenied')
    get(endpoint,dict(data,RoleId=replacement['RoleId']),code='AccessDenied')
    assert len(rows(db,'SELECT id FROM local_credentials')) == 1
    release(endpoint,data['TaskArn'])


def test_bound_role_stays_remote_when_iam_is_added_or_discovery_removed(status_services):
    combined = os.environ.get('AWS_MOCK_STS_IAM_BINARY')
    if not combined:pytest.skip('Set AWS_MOCK_STS_IAM_BINARY')
    iam, selected, owner, sts, endpoint, db, _ = setup(status_services)
    data = admission(endpoint,selected,task())
    original = get(endpoint,data)
    sts.kill();sts.wait(timeout=10)
    sts, endpoint, _ = status_services('sts',binary=combined)
    local = api('iam',endpoint)
    other = role(local)
    assert other['RoleId'] != selected['RoleId']
    assert get(endpoint,data) == original
    owner.kill();owner.wait(timeout=10)
    get(endpoint,data,code='InternalError')
    sts.kill();sts.wait(timeout=10)
    sts, endpoint, _ = status_services('sts',binary=combined,discovery=False)
    get(endpoint,data,code='ServiceDisabled')
    release(endpoint,data['TaskArn'])
    assert rows(db,'SELECT released FROM sts_ecs_credentials') == [(1,)]


def test_existing_local_catalog_stays_authoritative_without_iam_module(status_services):
    combined = os.environ.get('AWS_MOCK_STS_IAM_BINARY')
    if not combined:pytest.skip('Set AWS_MOCK_STS_IAM_BINARY')
    _, iam_url, _ = status_services('iam')
    remote = role(api('iam',iam_url))
    sts, endpoint, db = status_services('sts',binary=combined)
    iam = api('iam',endpoint)
    local = role(iam)
    assert local['RoleId'] != remote['RoleId']
    data = admission(endpoint,local,task())
    original = get(endpoint,data)
    sts.kill();sts.wait(timeout=10)
    sts, endpoint, _ = status_services('sts')
    assert get(endpoint,data) == original
    assert rows(db,'SELECT * FROM sts_remote_roles') == []
    # Removing the local role does not authorize fallback to the remote namesake.
    with sqlite3.connect(db) as sql:sql.execute("DELETE FROM iam_resources WHERE kind='Role'")
    get(endpoint,data,code='AccessDenied')
    release(endpoint,data['TaskArn'])


def test_task_release_is_scoped_and_does_not_revoke_sibling_sessions(services):
    _, selected, _, _, endpoint, db, _ = setup(services)
    tasks = [admission(endpoint,selected,task()) for _ in range(2)]
    credentials = [get(endpoint,data)['Credentials'] for data in tasks]
    release(endpoint,tasks[0]['TaskArn'])
    error('InvalidClientTokenId',api('sts',endpoint,credentials[0]).get_caller_identity)
    assert api('sts',endpoint,credentials[1]).get_caller_identity()['UserId'].endswith(tasks[1]['TaskArn'].rsplit('/',1)[1])
    assert get(endpoint,tasks[1])['Credentials'] == credentials[1]
    assert rows(db,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'") == [(1,)]
