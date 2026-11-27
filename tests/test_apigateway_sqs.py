import json
import os
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET

import pytest
import requests
from test_apigateway import deploy,start
from test_apigatewayv2 import error
from test_sns import client


def setup(api,uri,template='Action=SendMessage&MessageBody=$util.urlEncode($input.body)',role='arn:aws:iam::000000000000:role/gateway',json_protocol=False):
    created=api.create_rest_api(name='sqs-integration');fields=dict(restApiId=created['id'],resourceId=created['rootResourceId'],httpMethod='ANY')
    api.put_method(**fields,authorizationType='NONE')
    parameters={'integration.request.header.Content-Type':"'application/x-amz-json-1.0'" if json_protocol else "'application/x-www-form-urlencoded'"}
    api.put_integration(**fields,type='AWS',integrationHttpMethod='POST',uri=uri,credentials=role,requestParameters=parameters,requestTemplates={'application/json':template})
    for code,pattern in [('200',''),('400','4[0-9]{2}'),('500','5[0-9]{2}')]:
        api.put_method_response(**fields,statusCode=code,responseParameters={'method.response.header.Content-Type':False})
        api.put_integration_response(**fields,statusCode=code,selectionPattern=pattern,responseParameters={'method.response.header.Content-Type':'integration.response.header.Content-Type'})
    deploy(api,fields['restApiId'])
    return fields


def address(endpoint,fields):return endpoint+f'/_aws/apigateway-rest/{fields["restApiId"]}/prod/'
def message_id(response):return ET.fromstring(response.content).find('.//{*}MessageId').text


def test_sqs_path_fifo_attributes_failed_write_and_restart(emulator,name):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs')
    queue=sqs.create_queue(QueueName=name+'.fifo',Attributes={'FifoQueue':'true'})['QueueUrl']
    template='Action=SendMessage&MessageBody=$util.urlEncode($input.body)&MessageGroupId=group&MessageDeduplicationId=$util.urlEncode($input.params("token"))&MessageAttribute.1.Name=source&MessageAttribute.1.Value.DataType=String&MessageAttribute.1.Value.StringValue=gateway'
    fields=setup(api,f'arn:aws:apigateway:us-east-1:sqs:path/000000000000/{name}.fifo',template)
    url=address(endpoint,fields);body={'message':'quotes " and + & = % snowman ☃'}
    response=requests.post(url+'?token=first',json=body,timeout=5)
    assert response.status_code==200,response.text
    mid=message_id(response)
    assert message_id(requests.post(url+'?token=first',json=body,timeout=5))==mid
    process.kill();process.wait(timeout=10);start(emulator)
    received=sqs.receive_message(QueueUrl=queue,MessageAttributeNames=['All'])['Messages']
    assert len(received)==1 and json.loads(received[0]['Body'])==body and received[0]['MessageId']==mid
    assert received[0]['MessageAttributes']['source']=={'DataType':'String','StringValue':'gateway'}
    sqs.delete_message(QueueUrl=queue,ReceiptHandle=received[0]['ReceiptHandle'])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_gateway_send BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'send failed'); END")
    assert requests.post(url+'?token=second',json=body,timeout=5).status_code==500
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_gateway_send')
    assert 'Messages' not in sqs.receive_message(QueueUrl=queue)
    assert requests.post(url+'?token=second',json=body,timeout=5).status_code==200
    assert len(sqs.receive_message(QueueUrl=queue)['Messages'])==1
    sqs.delete_queue(QueueUrl=queue)
    failed=requests.post(url+'?token=third',json=body,timeout=5)
    assert failed.status_code==400 and 'NonExistentQueue' in failed.text
    api.delete_rest_api(restApiId=fields['restApiId'])


def test_sqs_action_json_batch_response_mapping_and_openapi(emulator,name):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs');queue=sqs.create_queue(QueueName=name)['QueueUrl']
    fields=setup(api,'arn:aws:apigateway:us-east-1:sqs:action/SendMessageBatch','$input.body',json_protocol=True)
    url=address(endpoint,fields)
    response=requests.post(url,json={'QueueUrl':queue,'Entries':[{'Id':'good','MessageBody':'one','MessageAttributes':{'n':{'DataType':'Number','StringValue':'12.50'}}},{'Id':'bad','MessageBody':''}]},timeout=5)
    assert response.status_code==200,response.text
    output=response.json();assert len(output['Successful'])==1 and output['Failed'][0]['Id']=='bad'
    received=sqs.receive_message(QueueUrl=queue,MessageAttributeNames=['All'])['Messages'][0]
    assert received['Body']=='one' and received['MessageAttributes']['n']['StringValue']=='12.50'
    sqs.delete_message(QueueUrl=queue,ReceiptHandle=received['ReceiptHandle'])
    assert requests.post(url,json=[],timeout=5).status_code==400
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sqs:action/SendMessage'}])
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'add','path':'/responseTemplates/application~1json','value':'{"id":$input.json("$.MessageId"),"accepted":true}'}]);deploy(api,fields['restApiId'])
    result=requests.post(url,json={'QueueUrl':queue,'MessageBody':'mapped'},timeout=5).json()
    assert result['accepted'] and result['id']
    exported=api.get_export(restApiId=fields['restApiId'],stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    assert requests.post(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',json={'QueueUrl':queue,'MessageBody':'copied'},timeout=5).json()['accepted']
    api.delete_rest_api(restApiId=copied);api.delete_rest_api(restApiId=fields['restApiId']);sqs.delete_queue(QueueUrl=queue)


def test_sqs_query_fixed_mapping_precedence_and_explicit_queue_url(emulator,name):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs')
    first=sqs.create_queue(QueueName=name)['QueueUrl'];second=sqs.create_queue(QueueName=name+'-second')['QueueUrl']
    fields=setup(api,f'arn:aws:apigateway:us-east-1:sqs:action/SendMessage&QueueUrl=/{"000000000000"}/{name}&MessageBody=fixed','MessageBody=$util.urlEncode($input.body)')
    api.update_integration(**fields,patchOperations=[{'op':'add','path':'/requestParameters/integration.request.querystring.MessageBody','value':"'mapped'"}]);deploy(api,fields['restApiId'])
    response=requests.post(address(endpoint,fields)+'?Action=DeleteQueue',json={'hello':True},timeout=5)
    assert response.status_code==200,response.text
    assert json.loads(sqs.receive_message(QueueUrl=first)['Messages'][0]['Body'])=={'hello':True}
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':f'arn:aws:apigateway:us-east-1:sqs:path/000000000000/{name}'},
        {'op':'replace','path':'/requestTemplates/application~1json','value':f'Action=SendMessage&QueueUrl=$util.urlEncode("{second}")&MessageBody=explicit'}]);deploy(api,fields['restApiId'])
    assert requests.post(address(endpoint,fields),json={},timeout=5).status_code==200
    assert sqs.receive_message(QueueUrl=second)['Messages'][0]['Body']=='explicit'
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sqs:path/'},
        {'op':'replace','path':'/requestTemplates/application~1json','value':'$input.body'},
        {'op':'replace','path':'/requestParameters/integration.request.header.Content-Type','value':"'application/x-amz-json-1.0'"},
        {'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Target','value':"'AmazonSQS.SendMessage'"}]);deploy(api,fields['restApiId'])
    result=requests.post(address(endpoint,fields),json={'QueueUrl':second,'MessageBody':'json path'},timeout=5)
    assert result.status_code==200 and result.json()['MessageId']
    api.delete_rest_api(restApiId=fields['restApiId']);sqs.delete_queue(QueueUrl=first);sqs.delete_queue(QueueUrl=second)


def test_sqs_execution_role_region_stage_variables_and_snapshots(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs',account='111111111111',region='eu-west-1')
    queue=sqs.create_queue(QueueName=name)['QueueUrl'];fields=setup(api,'arn:aws:apigateway:eu-west-1:sqs:path/111111111111/${stageVariables.queue}',role='arn:aws:iam::111111111111:role/gateway')
    deploy(api,fields['restApiId'],variables={'queue':name});url=address(endpoint,fields)
    assert requests.post(url,json={},headers={'Authorization':'AWS4-HMAC-SHA256 Credential=222222222222/20200101/us-east-1/sqs/aws4_request'},timeout=5).status_code==200
    assert sqs.receive_message(QueueUrl=queue)['Messages']
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/credentials','value':'arn:aws:iam::000000000000:role/gateway'}])
    assert requests.post(url,json={},timeout=5).status_code==200
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json={},timeout=5).status_code==200
    deploy(api,fields['restApiId'])
    assert requests.post(url,json={},timeout=5).status_code==400
    error('BadRequestException',api.update_integration,**fields,patchOperations=[{'op':'replace','path':'/credentials','value':'arn:aws:iam::*:user/*'}])
    error('NotImplemented',api.update_integration,**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:unsupported:action/PutItem'}])
    api.delete_rest_api(restApiId=fields['restApiId']);sqs.delete_queue(QueueUrl=queue)


def test_sqs_receive_long_poll_and_delete_through_gateway(emulator,name):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs');queue=sqs.create_queue(QueueName=name)['QueueUrl']
    fields=setup(api,'arn:aws:apigateway:us-east-1:sqs:action/ReceiveMessage','$input.body',json_protocol=True)
    response={}
    thread=threading.Thread(target=lambda:response.update(value=requests.post(address(endpoint,fields),json={'QueueUrl':queue,'WaitTimeSeconds':5},timeout=10)));thread.start()
    time.sleep(.2);sqs.send_message(QueueUrl=queue,MessageBody='wake up');thread.join(timeout=10)
    assert not thread.is_alive() and response['value'].status_code==200
    message=response['value'].json()['Messages'][0];assert message['Body']=='wake up'
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':'arn:aws:apigateway:us-east-1:sqs:action/DeleteMessage'}]);deploy(api,fields['restApiId'])
    assert requests.post(address(endpoint,fields),json={'QueueUrl':queue,'ReceiptHandle':message['ReceiptHandle']},timeout=5).status_code==200
    assert 'Messages' not in sqs.receive_message(QueueUrl=queue)
    api.delete_rest_api(restApiId=fields['restApiId']);sqs.delete_queue(QueueUrl=queue)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'),reason='Requires REST-only executable')
def test_sqs_module_removal_preserves_integration_and_queue(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');sqs=client(endpoint,'sqs');queue=sqs.create_queue(QueueName=name)['QueueUrl']
    fields=setup(api,f'arn:aws:apigateway:us-east-1:sqs:path/000000000000/{name}');url=address(endpoint,fields)
    assert requests.post(url,json={'saved':True},timeout=5).status_code==200
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_APIGATEWAY_ONLY_BINARY'])
    assert requests.post(url,json={},timeout=5).status_code==501
    assert api.get_integration(**fields)['type']=='AWS'
    process.kill();process.wait(timeout=10);start(emulator)
    assert json.loads(sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'])=={'saved':True}
    assert requests.post(url,json={'restored':True},timeout=5).status_code==200
    api.delete_rest_api(restApiId=fields['restApiId']);sqs.delete_queue(QueueUrl=queue)
