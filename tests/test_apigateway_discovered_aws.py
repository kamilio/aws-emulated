"""Real REST AWS integrations across independent service databases."""
import concurrent.futures
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services
from test_apigateway import deploy
from test_apigateway_json_services import setup as json_setup, table, ROLE
from test_apigateway_sqs import setup as sqs_setup, address, message_id
from test_pipes import until
from test_sns import client
from test_service_discovery import publish
from test_stepfunctions import finished


@pytest.fixture
def gateway(services):
    process,endpoint,database=services('apigateway')
    return process,endpoint,database,client(endpoint,'apigateway')


def post(endpoint,fields,payload):
    return requests.post(address(endpoint,fields),json=payload,timeout=35)


def test_sqs_query_fifo_role_region_and_immutable_stage(gateway,services):
    _,endpoint,database,api=gateway
    _,queue_endpoint,_=services('sqs')
    sqs=client(queue_endpoint,'sqs',account='111122223333',region='eu-west-1')
    queue=sqs.create_queue(QueueName='orders.fifo',Attributes={'FifoQueue':'true'})['QueueUrl']
    template='Action=SendMessage&MessageBody=$util.urlEncode($input.body)&MessageGroupId=group&MessageDeduplicationId=$input.path("$.id")'
    fields=sqs_setup(api,'arn:aws:apigateway:eu-west-1:sqs:path/111122223333/orders.fifo',template,role='arn:aws:iam::111122223333:role/gateway')
    api.update_integration(**fields,patchOperations=[
        {'op':'add','path':'/requestParameters/integration.request.header.Authorization','value':"'untrusted-mapped-credentials'"},
        {'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Security-Token','value':"'untrusted-mapped-token'"}])
    deploy(api,fields['restApiId'])
    value={'id':'first','value':'quotes " + & = 雪'}
    response=post(endpoint,fields,value)
    assert response.status_code==200,response.text
    mid=message_id(response)
    assert message_id(post(endpoint,fields,value))==mid
    message=sqs.receive_message(QueueUrl=queue)['Messages'][0]
    assert message['MessageId']==mid and json.loads(message['Body'])==value
    sqs.delete_message(QueueUrl=queue,ReceiptHandle=message['ReceiptHandle'])
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/credentials','value':ROLE}])
    assert post(endpoint,fields,{'id':'before-deploy'}).status_code==200
    deploy(api,fields['restApiId'])
    failed=post(endpoint,fields,{'id':'after-deploy'})
    assert failed.status_code==400 and 'NonExistentQueue' in failed.text
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT service,remote FROM rest_gateway_backends').fetchall()==[('sqs',1)]
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='queues'").fetchall()


def test_sqs_json_batch_errors_and_long_poll_do_not_lock_gateway(gateway,services):
    _,endpoint,_,api=gateway;_,queue_endpoint,_=services('sqs');sqs=client(queue_endpoint,'sqs')
    queue=sqs.create_queue(QueueName='messages')['QueueUrl']
    fields=sqs_setup(api,'arn:aws:apigateway:us-east-1:sqs:action/SendMessageBatch','$input.body',json_protocol=True)
    result=post(endpoint,fields,{'QueueUrl':queue,'Entries':[{'Id':'good','MessageBody':'actual record'},{'Id':'bad','MessageBody':''}]})
    assert result.status_code==200,result.text
    assert len(result.json()['Successful'])==1 and result.json()['Failed'][0]['Id']=='bad'
    message=sqs.receive_message(QueueUrl=queue)['Messages'][0];assert message['Body']=='actual record'
    sqs.delete_message(QueueUrl=queue,ReceiptHandle=message['ReceiptHandle'])
    assert post(endpoint,fields,[]).status_code==400
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sqs:action/ReceiveMessage'}]);deploy(api,fields['restApiId'])
    with concurrent.futures.ThreadPoolExecutor() as pool:
        started=time.monotonic();pending=pool.submit(post,endpoint,fields,{'QueueUrl':queue,'WaitTimeSeconds':8})
        time.sleep(.2);before=time.monotonic();api.get_rest_api(restApiId=fields['restApiId']);assert time.monotonic()-before<1
        time.sleep(5.3);sqs.send_message(QueueUrl=queue,MessageBody='after five seconds')
        response=pending.result(timeout=5)
        assert response.status_code==200 and response.json()['Messages'][0]['Body']=='after five seconds',response.text
        assert time.monotonic()-started>5
    api.update_integration(**fields,patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Target','value':"'DynamoDB_20120810.ListTables'"}, {'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sqs:path/'}]);deploy(api,fields['restApiId'])
    assert post(endpoint,fields,{}).status_code==500


def test_dynamodb_native_errors_binary_values_and_openapi_restart(gateway,services):
    process,endpoint,_,api=gateway;backend,ddb_endpoint,_=services('dynamodb');ddb=client(ddb_endpoint,'dynamodb');table(ddb,'items')
    fields=json_setup(api,'dynamodb','PutItem')
    value={'TableName':'items','Item':{'id':{'S':'key'},'bytes':{'B':'AP8='},'number':{'N':'12345678901234567890.123456789'}},'ConditionExpression':'attribute_not_exists(id)'}
    assert post(endpoint,fields,value).status_code==200
    failure=post(endpoint,fields,value);assert failure.status_code==400 and 'ConditionalCheckFailedException' in failure.text
    assert ddb.get_item(TableName='items',Key={'id':{'S':'key'}})['Item']['bytes']=={'B':b'\x00\xff'}
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:dynamodb:path/'},{'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Target','value':"'DynamoDB_20120810.GetItem'"}]);deploy(api,fields['restApiId'])
    exported=api.get_export(restApiId=fields['restApiId'],stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    process.kill();process.wait(timeout=10);services('apigateway');backend.kill();backend.wait(timeout=10);services('dynamodb')
    for aid in [fields['restApiId'],copied]:
        response=post(endpoint,{'restApiId':aid},{'TableName':'items','Key':{'id':{'S':'key'}}})
        assert response.status_code==200,response.text
        assert response.json()['Item']['number']==value['Item']['number'] and response.json()['Item']['bytes']=={'B':'AP8='}


def test_workflow_standard_express_failure_long_wait_and_gateway_timeout(gateway,services):
    _,endpoint,_,api=gateway;_,state_endpoint,state_db=services('states');states=client(state_endpoint,'stepfunctions')
    definition={'StartAt':'Wait','States':{'Wait':{'Type':'Wait','Seconds':6,'Next':'Done'},'Done':{'Type':'Pass','End':True}}}
    arn=states.create_state_machine(name='express',type='EXPRESS',roleArn=ROLE,definition=json.dumps(definition))['stateMachineArn']
    fields=json_setup(api,'sync-states','StartSyncExecution')
    started=time.monotonic();response=post(endpoint,fields,{'stateMachineArn':arn,'input':'{"native":"result"}'})
    assert response.status_code==200 and response.json()['status']=='SUCCEEDED',response.text
    assert time.monotonic()-started>=5 and json.loads(response.json()['output'])=={'native':'result'}
    failed=states.create_state_machine(name='failed',type='EXPRESS',roleArn=ROLE,definition=json.dumps({'StartAt':'Fail','States':{'Fail':{'Type':'Fail','Error':'ExpectedFailure'}}}))['stateMachineArn']
    response=post(endpoint,fields,{'stateMachineArn':failed,'input':'{}'})
    assert response.status_code==200 and response.json()['status']=='FAILED' and response.json()['error']=='ExpectedFailure'
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/timeoutInMillis','value':'50'}]);deploy(api,fields['restApiId'])
    response=post(endpoint,fields,{'stateMachineArn':arn,'name':'after-timeout','input':'{}'});assert response.status_code==504
    def completed():
        with sqlite3.connect(state_db) as db:return db.execute("SELECT 1 FROM stepfunctions_executions WHERE json_extract(document,'$.name')='after-timeout' AND status='SUCCEEDED'").fetchone()
    until(completed,timeout=12)
    standard=states.create_state_machine(name='standard',roleArn=ROLE,definition=json.dumps({'StartAt':'Done','States':{'Done':{'Type':'Pass','End':True}}}))['stateMachineArn']
    other=json_setup(api,'states','StartExecution')
    response=post(endpoint,other,{'stateMachineArn':standard,'name':'standard','input':'{}'});assert response.status_code==200,response.text
    assert finished(states,response.json()['executionArn'])['status']=='SUCCEEDED'


def test_destination_outage_missing_discovery_and_invalid_endpoint_fail_closed(gateway,services):
    _,endpoint,database,api=gateway;process,queue_endpoint,_=services('sqs');sqs=client(queue_endpoint,'sqs')
    queue=sqs.create_queue(QueueName='outage')['QueueUrl'];fields=sqs_setup(api,'arn:aws:apigateway:us-east-1:sqs:action/SendMessage','$input.body',json_protocol=True)
    body={'QueueUrl':queue,'MessageBody':'recover'}
    process.kill();process.wait(timeout=10);assert post(endpoint,fields,body).status_code==502
    services('sqs');assert post(endpoint,fields,body).status_code==200
    publication=database.parent.parent
    for endpoints in [{},{'sqs':'https://sqs.us-east-1.amazonaws.com'},{'sqs':'http://127.0.0.1:9/invalid'}]:
        publish(publication,endpoints);assert post(endpoint,fields,body).status_code==502
    publish(publication,services.endpoints);assert post(endpoint,fields,body).status_code==200
    api.delete_rest_api(restApiId=fields['restApiId'])
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_backend_ownership_survives_module_changes_and_redeployment(services,emulator,tmp_path,mode):
    local=mode!='remote'
    bare=os.environ.get('AWS_MOCK_APIGATEWAY_BINARY');combined=os.environ.get('AWS_MOCK_APIGATEWAY_COMBINED_BINARY')
    if not bare or not combined:pytest.skip('Set standalone and combined gateway binaries')
    _,remote_endpoint,_=services('sqs');remote=client(remote_endpoint,'sqs');remote_queue=remote.create_queue(QueueName='ownership')['QueueUrl']
    original=os.environ.get('AWS_MOCK_APIGATEWAY_LEGACY_BINARY') if mode=='legacy' else combined if local else bare
    if not original:pytest.skip('Set AWS_MOCK_APIGATEWAY_LEGACY_BINARY')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    api=client(endpoint,'apigateway')
    if local:client(endpoint,'sqs').create_queue(QueueName='ownership')
    fields=sqs_setup(api,'arn:aws:apigateway:us-east-1:sqs:path/000000000000/ownership')
    if mode=='legacy':
        with sqlite3.connect(database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='rest_gateway_backends'").fetchall()
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=bare if local else combined)
    if not local:client(endpoint,'sqs').create_queue(QueueName='ownership')
    deploy(api,fields['restApiId'])
    response=post(endpoint,fields,{'after':'module-change'})
    assert response.status_code==(501 if local else 200),response.text
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM rest_gateway_backends').fetchone()[0]==int(not local)
    if local:assert not remote.receive_message(QueueUrl=remote_queue).get('Messages')
    else:
        assert json.loads(remote.receive_message(QueueUrl=remote_queue)['Messages'][0]['Body'])=={'after':'module-change'}
        assert not client(endpoint,'sqs').receive_message(QueueUrl=endpoint+'/000000000000/ownership').get('Messages')
    process.kill();process.wait(timeout=10);emulator(executable=combined if local else bare)
    assert post(endpoint,fields,{'restored':True}).status_code==200


def test_failed_deployment_rolls_back_backend_ownership(gateway,services):
    _,endpoint,database,api=gateway
    created=api.create_rest_api(name='failed-deployment');fields=dict(restApiId=created['id'],resourceId=created['rootResourceId'],httpMethod='POST')
    api.put_method(**fields,authorizationType='NONE')
    api.put_integration(**fields,type='AWS',integrationHttpMethod='POST',uri='arn:aws:apigateway:us-east-1:sqs:action/SendMessage')
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_deployment BEFORE INSERT ON rest_gateway_resources WHEN NEW.kind='deployments' BEGIN SELECT RAISE(ABORT,'deployment failed'); END")
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError,match='InternalError'):deploy(api,fields['restApiId'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_deployment')
    deploy(api,fields['restApiId'])
    assert post(endpoint,fields,{}).status_code==502


def test_sqs_json_path_defaults_queue_and_preserves_explicit_override(gateway,services):
    _,endpoint,_,api=gateway;_,queue_endpoint,_=services('sqs');sqs=client(queue_endpoint,'sqs')
    first=sqs.create_queue(QueueName='first')['QueueUrl'];second=sqs.create_queue(QueueName='second')['QueueUrl']
    fields=sqs_setup(api,'arn:aws:apigateway:us-east-1:sqs:path/000000000000/first','$input.body',json_protocol=True)
    api.update_integration(**fields,patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Target','value':"'AmazonSQS.SendMessage'"}]);deploy(api,fields['restApiId'])
    response=post(endpoint,fields,{'MessageBody':'implicit queue'})
    assert response.status_code==200,response.text
    assert sqs.receive_message(QueueUrl=first)['Messages'][0]['Body']=='implicit queue'
    response=post(endpoint,fields,{'QueueUrl':second,'MessageBody':'explicit queue'})
    assert response.status_code==200,response.text
    assert sqs.receive_message(QueueUrl=second)['Messages'][0]['Body']=='explicit queue'
