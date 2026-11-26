import json

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client
from test_sqs_dead_letters import queues, receive
from test_sqs_redrive import arn, wait_task


def allow(api,queue,permission,origins=None):
    policy={'redrivePermission':permission}
    if origins is not None:policy['sourceQueueArns']=origins
    api.set_queue_attributes(QueueUrl=queue,Attributes={'RedriveAllowPolicy':json.dumps(policy)})


@pytest.mark.parametrize('fifo',[False,True])
def test_dead_letter_permission_controls_attachment_and_each_transfer(emulator,name,fifo):
    process,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name,fifo)
    target=arn(api,dlq);policy=json.dumps({'deadLetterTargetArn':target,'maxReceiveCount':1})
    allow(api,dlq,'denyAll')
    with pytest.raises(ClientError):api.set_queue_attributes(QueueUrl=source,Attributes={'RedrivePolicy':policy})
    # Existing relationships remain stored, and unrelated queue updates still work.
    api.set_queue_attributes(QueueUrl=source,Attributes={'MessageRetentionPeriod':'600'})
    assert json.loads(api.get_queue_attributes(QueueUrl=source,AttributeNames=['RedrivePolicy'])['Attributes']['RedrivePolicy'])['deadLetterTargetArn']==target
    options={'MessageGroupId':'group','MessageDeduplicationId':'id'} if fifo else {}
    sent=api.send_message(QueueUrl=source,MessageBody='preserve until admitted',**options)['MessageId']
    assert receive(api,source)[0]['MessageId']==sent
    assert receive(api,source)[0]['Attributes']['ApproximateReceiveCount']=='2'
    assert not receive(api,dlq)
    process.kill();process.wait(timeout=10);emulator()
    assert receive(api,source)[0]['MessageId']==sent
    allow(api,dlq,'byQueue',[origin+'-wrong'])
    assert receive(api,source)[0]['MessageId']==sent
    allow(api,dlq,'byQueue',[origin])
    assert not receive(api,source)
    moved=receive(api,dlq)[0]
    assert moved['MessageId']==sent and moved['Attributes']['ApproximateReceiveCount']=='5'
    # The inbound allow policy does not prohibit explicit recovery out of the DLQ.
    allow(api,dlq,'denyAll')
    api.start_message_move_task(SourceArn=target)
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==1
    assert receive(api,source)[0]['Body']=='preserve until admitted'


def test_dead_letter_permission_accepts_future_sources_and_rejects_unlisted_create(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs')
    origin='arn:aws:sqs:us-east-1:000000000000:'+name+'-source'
    dead=api.create_queue(QueueName=name+'-dead',Attributes={'RedriveAllowPolicy':json.dumps({'redrivePermission':'byQueue','sourceQueueArns':[origin]})})['QueueUrl']
    policy=json.dumps({'deadLetterTargetArn':arn(api,dead),'maxReceiveCount':'2'})
    source=api.create_queue(QueueName=name+'-source',Attributes={'RedrivePolicy':policy})['QueueUrl']
    assert arn(api,source)==origin
    with pytest.raises(ClientError):api.create_queue(QueueName=name+'-unlisted',Attributes={'RedrivePolicy':policy})
    assert not api.list_queues(QueueNamePrefix=name+'-unlisted').get('QueueUrls')
    api.set_queue_attributes(QueueUrl=dead,Attributes={'RedriveAllowPolicy':''})
    assert api.create_queue(QueueName=name+'-unlisted',Attributes={'RedrivePolicy':policy})['QueueUrl']


@pytest.mark.parametrize('policy',[
    '[]','null','true','"string"','{bad',
    json.dumps({'redrivePermission':None}),json.dumps({'redrivePermission':'ALLOWALL'}),
    json.dumps({'redrivePermission':'byQueue'}),json.dumps({'redrivePermission':'byQueue','sourceQueueArns':[]}),
    json.dumps({'redrivePermission':'allowAll','sourceQueueArns':[]}),json.dumps({'sourceQueueArns':[]}),
    json.dumps({'redrivePermission':'byQueue','sourceQueueArns':'arn:aws:sqs:us-east-1:000000000000:queue'}),
    json.dumps({'redrivePermission':'byQueue','sourceQueueArns':[None]}),
    json.dumps({'redrivePermission':'byQueue','sourceQueueArns':['arn:aws:sqs:us-west-2:000000000000:queue']}),
    json.dumps({'redrivePermission':'byQueue','sourceQueueArns':['arn:aws:sns:us-east-1:000000000000:queue']}),
    json.dumps({'redrivePermission':'byQueue','sourceQueueArns':['arn:aws:sqs:us-east-1:000000000000:queue']*11}),
])
def test_invalid_dead_letter_permission_keeps_prior_configuration(emulator,name,policy):
    _,endpoint,_=emulator();api=client(endpoint,'sqs')
    queue=api.create_queue(QueueName=name,Attributes={'RedriveAllowPolicy':json.dumps({'redrivePermission':'denyAll'})})['QueueUrl']
    with pytest.raises(ClientError):api.set_queue_attributes(QueueUrl=queue,Attributes={'RedriveAllowPolicy':policy,'VisibilityTimeout':'99'})
    attributes=api.get_queue_attributes(QueueUrl=queue,AttributeNames=['All'])['Attributes']
    assert json.loads(attributes['RedriveAllowPolicy'])=={'redrivePermission':'denyAll'} and attributes['VisibilityTimeout']=='30'
    with pytest.raises(ClientError):api.create_queue(QueueName=name+'-invalid',Attributes={'RedriveAllowPolicy':policy})
    assert not api.list_queues(QueueNamePrefix=name+'-invalid').get('QueueUrls')


def test_dead_letter_permission_accepts_ten_sources_and_query_protocol(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    sources=[origin]+[origin+str(i) for i in range(9)]
    response=requests.post(endpoint,data={'Action':'SetQueueAttributes','Version':'2012-11-05','QueueUrl':dlq,'Attribute.1.Name':'RedriveAllowPolicy','Attribute.1.Value':json.dumps({'redrivePermission':'byQueue','sourceQueueArns':sources})},timeout=5)
    assert response.status_code==200,response.text
    api.send_message(QueueUrl=source,MessageBody='allowed via Query')
    assert receive(api,source);assert not receive(api,source)
    assert receive(api,dlq)[0]['Body']=='allowed via Query'
    for policy in [{},{'redrivePermission':'allowAll'}]:
        api.set_queue_attributes(QueueUrl=dlq,Attributes={'RedriveAllowPolicy':json.dumps(policy)})
        assert json.loads(api.get_queue_attributes(QueueUrl=dlq,AttributeNames=['RedriveAllowPolicy'])['Attributes']['RedriveAllowPolicy'])==policy


def test_missing_dead_letter_target_does_not_hide_source_messages(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    api.send_message(QueueUrl=source,MessageBody='target removed')
    first=receive(api,source)[0]
    api.delete_queue(QueueUrl=dlq)
    api.set_queue_attributes(QueueUrl=source,Attributes={'VisibilityTimeout':'0'})
    second=receive(api,source)[0]
    assert second['MessageId']==first['MessageId'] and second['Attributes']['ApproximateReceiveCount']=='2'
    api.create_queue(QueueName=dlq.rsplit('/',1)[1],Attributes={'RedriveAllowPolicy':json.dumps({'redrivePermission':'denyAll'}),'VisibilityTimeout':'0'})
    assert receive(api,source)[0]['MessageId']==first['MessageId']
    allow(api,dlq,'allowAll')
    assert not receive(api,source)
    assert receive(api,dlq)[0]['MessageId']==first['MessageId']


@pytest.mark.parametrize('attribute',['Policy','RedrivePolicy','RedriveAllowPolicy'])
def test_removed_queue_policies_are_absent_from_json_and_query_reads(emulator,name,attribute):
    process,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    values={
        'Policy':{'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':'*','Action':'sqs:SendMessage','Resource':origin}]},
        'RedrivePolicy':{'deadLetterTargetArn':arn(api,dlq),'maxReceiveCount':1},
        'RedriveAllowPolicy':{'redrivePermission':'denyAll'},
    }
    api.set_queue_attributes(QueueUrl=source,Attributes={attribute:json.dumps(values[attribute])})
    assert attribute in api.get_queue_attributes(QueueUrl=source,AttributeNames=['All'])['Attributes']
    api.set_queue_attributes(QueueUrl=source,Attributes={attribute:''})
    assert attribute not in api.get_queue_attributes(QueueUrl=source,AttributeNames=['All'])['Attributes']
    assert not api.get_queue_attributes(QueueUrl=source,AttributeNames=[attribute]).get('Attributes')
    assert api.create_queue(QueueName=source.rsplit('/',1)[1],Attributes={attribute:''})['QueueUrl']==source
    process.kill();process.wait(timeout=10);emulator()
    assert attribute not in api.get_queue_attributes(QueueUrl=source,AttributeNames=['All'])['Attributes']
    raw=requests.post(endpoint,data={'Action':'GetQueueAttributes','Version':'2012-11-05','QueueUrl':source,'AttributeName.1':attribute},timeout=5)
    assert raw.status_code==200 and f'>{attribute}<' not in raw.text
