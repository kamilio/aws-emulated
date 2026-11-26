import json
import os
import sqlite3
import xml.etree.ElementTree as ET

import requests
from test_sns import client
from test_rds import error


def policy(api, url):
    raw = api.get_queue_attributes(QueueUrl=url,AttributeNames=['Policy'])['Attributes'].get('Policy')
    return json.loads(raw) if raw else None


def start(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))
    api = client(endpoint,'sqs')
    url = api.create_queue(QueueName='permissions')['QueueUrl']
    return process, endpoint, database, api, url


def test_permissions_preserve_custom_policy_messages_and_restart(emulator):
    process, endpoint, _, api, url = start(emulator)
    arn = api.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    original = {'Sid':'existing','Effect':'Deny','Principal':'*','Action':'sqs:DeleteQueue','Resource':arn,'Condition':{'Bool':{'aws:SecureTransport':'false'}}}
    api.set_queue_attributes(QueueUrl=url,Attributes={'Policy':json.dumps({'Version':'2012-10-17','Id':'custom','Statement':original})})
    api.send_message(QueueUrl=url,MessageBody='keep me')
    grant = dict(QueueUrl=url,Label='writers',AWSAccountIds=['111111111111','222222222222'],Actions=['SendMessage','GetQueueAttributes'])
    api.add_permission(**grant)
    saved = policy(api,url)
    assert saved['Id'] == 'custom' and saved['Statement'][0] == original
    assert saved['Statement'][1] == {'Sid':'writers','Effect':'Allow','Principal':{'AWS':['arn:aws:iam::111111111111:root','arn:aws:iam::222222222222:root']},'Action':['SQS:SendMessage','SQS:GetQueueAttributes'],'Resource':arn}
    error('InvalidParameterValue',api.add_permission,**grant)
    assert policy(api,url) == saved
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))
    assert policy(api,url) == saved
    assert api.receive_message(QueueUrl=url)['Messages'][0]['Body'] == 'keep me'
    api.remove_permission(QueueUrl=url,Label='writers')
    assert policy(api,url)['Statement'] == [original]
    error('InvalidParameterValue',api.remove_permission,QueueUrl=url,Label='missing')
    api.remove_permission(QueueUrl=url,Label='existing')
    assert policy(api,url) is None
    api.add_permission(QueueUrl=url,Label='one',AWSAccountIds=['111111111111'],Actions=['*'])
    saved = policy(api,url)
    assert saved['Statement'][0]['Action'] == 'SQS:*'
    assert saved['Statement'][0]['Principal']['AWS'] == 'arn:aws:iam::111111111111:root'
    assert saved['Id'] == arn+'/SQSDefaultPolicy'


def test_query_json_interoperability_and_injected_write_rollback(emulator):
    _, endpoint, database, api, url = start(emulator)
    ns = {'s':'http://queue.amazonaws.com/doc/2012-11-05/'}
    def query(action, **extra):
        return requests.post(endpoint,data={'Action':action,'Version':'2012-11-05','QueueUrl':url,'Label':'query',**extra},timeout=5)
    response = query('AddPermission',**{'AWSAccountId.1':'123456789012','ActionName.1':'ReceiveMessage'})
    assert response.status_code == 200
    assert ET.fromstring(response.content).tag == '{'+ns['s']+'}AddPermissionResponse'
    saved = policy(api,url)
    excessive = query('AddPermission',Label='too-many',**{'AWSAccountId.1':'123456789012',**{'ActionName.'+str(n):'SendMessage' for n in range(1,9)}})
    assert excessive.status_code == 403 and 'OverLimit' in excessive.text
    assert policy(api,url) == saved
    assert saved['Statement'][0]['Principal']['AWS'] == 'arn:aws:iam::123456789012:root'
    assert saved['Statement'][0]['Action'] == 'SQS:ReceiveMessage'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_policy BEFORE UPDATE OF attributes ON queues BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',api.remove_permission,QueueUrl=url,Label='query')
    assert policy(api,url) == saved
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_policy')
    assert query('RemovePermission').status_code == 200
    assert policy(api,url) is None
    response = query('RemovePermission')
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext('.//s:Code',namespaces=ns) == 'InvalidParameterValue'


def test_invalid_grants_policy_limits_and_scope_do_not_change_state(emulator):
    _, endpoint, _, api, url = start(emulator)
    base = dict(QueueUrl=url,Label='grant',AWSAccountIds=['111111111111'],Actions=['SendMessage'])
    for changes in [{'Label':''},{'Label':'a'*81},{'Label':'with space'},{'AWSAccountIds':['arn:aws:iam::111111111111:root']},{'Actions':['sqs:SendMessage']},{'Actions':['Unknown']},{'Actions':['SendMessageBatch']}]:
        error('InvalidParameterValue',api.add_permission,**dict(base,**changes))
    for changes in [{'Actions':[]},{'AWSAccountIds':[]}]:
        error('MissingParameter',api.add_permission,**dict(base,**changes))
    for changes in [{'Actions':['SendMessage']*8},{'AWSAccountIds':['111111111111']*51}]:
        response = error('OverLimit',api.add_permission,**dict(base,**changes))
        assert response['ResponseMetadata']['HTTPStatusCode'] == 403
    assert policy(api,url) is None
    for i in range(20): api.add_permission(**dict(base,Label='permission-'+str(i)))
    saved = policy(api,url)
    error('OverLimit',api.add_permission,**base)
    assert policy(api,url) == saved
    other = client(endpoint,'sqs',account='222222222222')
    error('AWS.SimpleQueueService.NonExistentQueue',other.add_permission,**base)
    error('AWS.SimpleQueueService.NonExistentQueue',client(endpoint,'sqs',region='eu-west-1').remove_permission,QueueUrl=url,Label='permission-0')
    for document, expected in [({'Id':'x'*8192,'Statement':[]},'OverLimit'), ([], 'InvalidAttributeValue'), ({'Statement':'bad'},'InvalidAttributeValue')]:
        raw=json.dumps(document)
        api.set_queue_attributes(QueueUrl=url,Attributes={'Policy':raw})
        error(expected,api.add_permission,**base)
        assert api.get_queue_attributes(QueueUrl=url,AttributeNames=['Policy'])['Attributes']['Policy'] == raw
    api.set_queue_attributes(QueueUrl=url,Attributes={'Policy':''})
    api.add_permission(**dict(base,AWSAccountIds=['111111111111']*30))
    saved=policy(api,url)
    error('OverLimit',api.add_permission,**dict(base,Label='another',AWSAccountIds=['222222222222']*21))
    assert policy(api,url) == saved
