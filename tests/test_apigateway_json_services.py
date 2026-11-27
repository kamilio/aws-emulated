import json
import os
import sqlite3
import time

import pytest
import requests
from test_apigateway import deploy,start
from test_apigatewayv2 import error
from test_sns import client
from test_stepfunctions import finished

ROLE='arn:aws:iam::000000000000:role/gateway'


def table(db,name):
    db.create_table(TableName=name,BillingMode='PAY_PER_REQUEST',KeySchema=[{'AttributeName':'id','KeyType':'HASH'}],AttributeDefinitions=[{'AttributeName':'id','AttributeType':'S'}])


def setup(api,service,action,template='$input.body',role=ROLE):
    created=api.create_rest_api(name='json-service');fields=dict(restApiId=created['id'],resourceId=created['rootResourceId'],httpMethod='POST')
    api.put_method(**fields,authorizationType='NONE')
    api.put_integration(**fields,type='AWS',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:{service}:action/{action}',credentials=role,requestTemplates={'application/json':template})
    for code,pattern in [('200',''),('400','4[0-9]{2}'),('500','5[0-9]{2}')]:
        api.put_method_response(**fields,statusCode=code,responseParameters={'method.response.header.Content-Type':False})
        # Existing configurations commonly use an empty template for passthrough.
        api.put_integration_response(**fields,statusCode=code,selectionPattern=pattern,responseTemplates={'application/json':''},responseParameters={'method.response.header.Content-Type':'integration.response.header.Content-Type'})
    deploy(api,fields['restApiId']);return fields


def address(endpoint,fields):return endpoint+f'/_aws/apigateway-rest/{fields["restApiId"]}/prod/'


def test_dynamodb_template_conditions_transactions_errors_restart(emulator,name):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway');db=client(endpoint,'dynamodb');table(db,name)
    template='{"TableName":"'+name+'","Item":{"id":{"S":$input.json("$.id")},"value":{"S":$input.json("$.value")},"method":{"S":"$context.httpMethod"}},"ConditionExpression":"attribute_not_exists(id)"}'
    fields=setup(api,'dynamodb','PutItem',template);url=address(endpoint,fields)
    data={'id':'one','value':'quoted " + & = ☃'}
    response=requests.post(url,json=data,timeout=5);assert response.status_code==200 and response.json()=={},response.text
    item=db.get_item(TableName=name,Key={'id':{'S':'one'}})['Item'];assert item['value']['S']==data['value'] and item['method']['S']=='POST'
    rejected=requests.post(url,json=data,timeout=5);assert rejected.status_code==400 and 'ConditionalCheckFailedException' in rejected.text
    with sqlite3.connect(database) as conn:conn.execute("CREATE TRIGGER fail_gateway_put BEFORE INSERT ON dynamodb_items BEGIN SELECT RAISE(FAIL,'put failed'); END")
    assert requests.post(url,json={'id':'rollback','value':'lost'},timeout=5).status_code==500
    with sqlite3.connect(database) as conn:conn.execute('DROP TRIGGER fail_gateway_put')
    assert 'Item' not in db.get_item(TableName=name,Key={'id':{'S':'rollback'}})
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:dynamodb:action/TransactWriteItems'},{'op':'replace','path':'/requestTemplates/application~1json','value':'$input.body'}])
    deploy(api,fields['restApiId'])
    tx={'TransactItems':[{'Put':{'TableName':name,'Item':{'id':{'S':'a'},'n':{'N':'12345678901234567890.123456789'}}}},{'Put':{'TableName':name,'Item':{'id':{'S':'b'},'bytes':{'B':'AP8='}}}}]}
    assert requests.post(url,json=tx,timeout=5).status_code==200
    process.kill();process.wait(timeout=10);start(emulator)
    assert db.get_item(TableName=name,Key={'id':{'S':'a'}})['Item']['n']=={'N':'12345678901234567890.123456789'}
    assert db.get_item(TableName=name,Key={'id':{'S':'b'}})['Item']['bytes']=={'B':b'\x00\xff'}
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:dynamodb:action/GetItem'}]);deploy(api,fields['restApiId'])
    result=requests.post(url,json={'TableName':name,'Key':{'id':{'S':'b'}}},timeout=5)
    assert result.status_code==200 and result.json()['Item']['bytes']=={'B':'AP8='}
    assert requests.post(url,json=[],timeout=5).status_code==400
    api.delete_rest_api(restApiId=fields['restApiId']);db.delete_table(TableName=name)


def test_dynamodb_root_path_header_scope_openapi_and_snapshots(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');db=client(endpoint,'dynamodb',account='111111111111',region='eu-west-1');table(db,name)
    fields=setup(api,'dynamodb','PutItem',role='arn:aws:iam::111111111111:role/gateway')
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:eu-west-1:dynamodb:path/'},{'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Target','value':"'DynamoDB_20120810.PutItem'"}]);deploy(api,fields['restApiId'])
    url=address(endpoint,fields);payload={'TableName':name,'Item':{'id':{'S':'first'}}}
    assert requests.post(url,json=payload,timeout=5).status_code==200
    assert db.get_item(TableName=name,Key={'id':{'S':'first'}})['Item']==payload['Item']
    exported=api.get_export(restApiId=fields['restApiId'],stageName='prod',exportType='swagger',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    assert requests.post(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',json={'TableName':name,'Item':{'id':{'S':'copied'}}},timeout=5).status_code==200
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/credentials','value':ROLE}])
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json=payload,timeout=5).status_code==200
    deploy(api,fields['restApiId'])
    assert requests.post(url,json=payload,timeout=5).status_code==400
    error('NotImplemented',api.update_integration,**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:dynamodb:path/nonexistent'}])
    api.delete_rest_api(restApiId=copied);api.delete_rest_api(restApiId=fields['restApiId']);db.delete_table(TableName=name)


def workflow(states,db_name,name,kind='STANDARD',wait=0):
    steps={'Write':{'Type':'Task','Resource':'arn:aws:states:::dynamodb:putItem','Parameters':{'TableName':db_name,'Item':{'id':{'S.$':'$.id'},'value':{'S.$':'$.value'}}},'ResultPath':None,'End':True}}
    if wait:steps={'Wait':{'Type':'Wait','Seconds':wait,'Next':'Write'},**steps}
    return states.create_state_machine(name=name,type=kind,roleArn=ROLE,definition=json.dumps({'StartAt':next(iter(steps)),'States':steps}))['stateMachineArn']


def test_stepfunctions_start_execution_writes_table_idempotency_and_restart(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');db=client(endpoint,'dynamodb');states=client(endpoint,'stepfunctions');table(db,name)
    arn=workflow(states,name,name,wait=1)
    template=r'''{"stateMachineArn":"ARN","name":$input.json("$.id"),"input":"$util.escapeJavaScript($input.body).replaceAll("\\'","'")"}'''.replace('ARN',arn)
    fields=setup(api,'states','StartExecution',template);url=address(endpoint,fields)
    data={'id':'first', 'value':"it's quoted \" and snowman ☃"}
    response=requests.post(url,json=data,timeout=5)
    assert response.status_code==200,response.text
    execution=response.json()['executionArn']
    assert requests.post(url,json=data,timeout=5).json()['executionArn']==execution
    process.kill();process.wait(timeout=10);start(emulator)
    assert finished(states,execution)['status']=='SUCCEEDED'
    assert db.get_item(TableName=name,Key={'id':{'S':'first'}})['Item']['value']['S']==data['value']
    # A different input cannot reuse a standard execution name.
    response=requests.post(url,json={'id':'first','value':'different'},timeout=5)
    assert response.status_code==400 and 'ExecutionAlreadyExists' in response.text
    api.delete_rest_api(restApiId=fields['restApiId']);states.delete_state_machine(stateMachineArn=arn);db.delete_table(TableName=name)


def test_sync_express_result_failure_and_gateway_timeout_does_not_cancel(emulator,name):
    _,endpoint,database=start(emulator);api=client(endpoint,'apigateway');db=client(endpoint,'dynamodb');states=client(endpoint,'stepfunctions');table(db,name)
    arn=workflow(states,name,name,kind='EXPRESS')
    fields=setup(api,'states','StartSyncExecution');url=address(endpoint,fields)
    payload={'stateMachineArn':arn,'name':'sync','input':json.dumps({'id':'sync','value':'completed'})}
    result=requests.post(url,json=payload,timeout=10).json()
    assert result['status']=='SUCCEEDED' and json.loads(result['output'])=={'id':'sync','value':'completed'}
    assert db.get_item(TableName=name,Key={'id':{'S':'sync'}})['Item']['value']['S']=='completed'
    failed=states.create_state_machine(name=name+'-fail',type='EXPRESS',roleArn=ROLE,definition=json.dumps({'StartAt':'Fail','States':{'Fail':{'Type':'Fail','Error':'Declined','Cause':'local'}}}))['stateMachineArn']
    response=requests.post(url,json={'stateMachineArn':failed,'input':'{}'},timeout=10)
    assert response.status_code==200 and response.json()['status']=='FAILED' and response.json()['error']=='Declined'
    slow=workflow(states,name,name+'-slow',kind='EXPRESS',wait=1)
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sync-states:action/StartSyncExecution'},{'op':'replace','path':'/timeoutInMillis','value':'50'}]);deploy(api,fields['restApiId'])
    response=requests.post(url,json={'stateMachineArn':slow,'name':'continues','input':json.dumps({'id':'after-timeout','value':'still runs'})},timeout=5)
    assert response.status_code==504,response.text
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        found=db.get_item(TableName=name,Key={'id':{'S':'after-timeout'}}).get('Item')
        if found:break
        time.sleep(.05)
    assert found['value']['S']=='still runs'
    with sqlite3.connect(database) as conn:
        rows=conn.execute("SELECT document FROM stepfunctions_executions").fetchall()
        assert any(json.loads(row[0]).get('name')=='continues' and json.loads(row[0])['status']=='SUCCEEDED' for row in rows)
    api.delete_rest_api(restApiId=fields['restApiId'])
    for machine in [arn,failed,slow]:states.delete_state_machine(stateMachineArn=machine)
    db.delete_table(TableName=name)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'),reason='Requires REST-only executable')
def test_json_service_module_removal_and_restore(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');db=client(endpoint,'dynamodb');states=client(endpoint,'stepfunctions');table(db,name)
    arn=workflow(states,name,name)
    ddb=setup(api,'dynamodb','PutItem');sfn=setup(api,'states','StartExecution')
    assert requests.post(address(endpoint,ddb),json={'TableName':name,'Item':{'id':{'S':'saved'}}},timeout=5).status_code==200
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_APIGATEWAY_ONLY_BINARY'])
    for fields in [ddb,sfn]:
        assert requests.post(address(endpoint,fields),json={},timeout=5).status_code==501
        assert api.get_integration(**fields)['type']=='AWS'
    process.kill();process.wait(timeout=10);start(emulator)
    assert db.get_item(TableName=name,Key={'id':{'S':'saved'}})['Item']['id']=={'S':'saved'}
    result=requests.post(address(endpoint,sfn),json={'stateMachineArn':arn,'input':json.dumps({'id':'restored','value':'yes'})},timeout=5).json()
    assert finished(states,result['executionArn'])['status']=='SUCCEEDED'
    for fields in [ddb,sfn]:api.delete_rest_api(restApiId=fields['restApiId'])
    states.delete_state_machine(stateMachineArn=arn);db.delete_table(TableName=name)
