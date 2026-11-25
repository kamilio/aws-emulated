import json
import os

import pytest
from test_eventbridge import client, rule, event
from test_lambda_runtime import client as functions, create, deployment
from test_sns import client as service, queue, messages

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires official Lambda runtime and Docker')


def test_eventbridge_invokes_real_lambda_alias_and_preserves_async_destinations(emulator,name):
    process,endpoint,_=emulator();api,fn,sqs=client(endpoint),functions(endpoint),service(endpoint,'sqs')
    config=create(fn,name,'def handler(event, context):\n return {"received":event,"version":context.function_version}\n',Publish=True)
    alias=fn.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    url,arn=queue(sqs,'eventbridge-lambda-output')
    fn.put_function_event_invoke_config(FunctionName=name,Qualifier='live',MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':arn}})
    rule(api)
    result=api.put_targets(Rule='orders',Targets=[{'Id':'function','Arn':alias,'InputPath':'$.detail'}])
    assert result['FailedEntryCount']==0
    event(api,detail={'order':42})
    received=messages(sqs,url,wait=10);assert len(received)==1
    record=json.loads(received[0]['Body'])
    assert record['requestPayload']=={'order':42}
    assert record['responsePayload']=={'received':{'order':42},'version':'1'}
    assert record['requestContext']['functionArn']==alias
    process.kill();process.wait(timeout=10);emulator()
    assert messages(sqs,url,wait=1)==[]
    fn.update_function_code(FunctionName=name,ZipFile=deployment('def handler(event, context):\n return {"received":event,"version":context.function_version,"updated":True}\n'),Publish=True)
    fn.update_alias(FunctionName=name,Name='live',FunctionVersion='2')
    forwarded=api.create_event_bus(Name='lambda-forward')['EventBusArn']
    rule(api,bus='lambda-forward')
    assert api.put_targets(EventBusName='lambda-forward',Rule='orders',Targets=[{'Id':'function','Arn':alias,'InputPath':'$.detail'}])['FailedEntryCount']==0
    assert api.put_targets(Rule='orders',Targets=[{'Id':'function','Arn':forwarded}])['FailedEntryCount']==0
    event(api,detail={'order':43})
    record=json.loads(messages(sqs,url,wait=10)[0]['Body'])
    assert record['responsePayload']=={'received':{'order':43},'version':'2','updated':True}
    fn.delete_function(FunctionName=name)
