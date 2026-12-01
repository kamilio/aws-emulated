import base64
import json
import sqlite3
import os
import xml.etree.ElementTree as ET

import boto3
import requests
import pytest
from botocore.exceptions import ClientError
from botocore.config import Config


NS = {"s": "http://queue.amazonaws.com/doc/2012-11-05/"}


def test_large_queue_catalog_requires_explicit_page_size_for_tokens(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_SQS_BINARY"))
    api = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(retries={"max_attempts": 0}))
    dlq = api.create_queue(QueueName="catalog-dead-letters")["QueueUrl"]
    arn = api.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    policy = json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": 2})
    sources = [api.create_queue(QueueName=f"source-{index:04}", Attributes={"RedrivePolicy": policy})["QueueUrl"]
               for index in range(1001)]
    for method, arguments, member, action in [
        (api.list_queues, {"QueueNamePrefix": "source-"}, "QueueUrls", "ListQueues"),
        (api.list_dead_letter_source_queues, {"QueueUrl": dlq}, "queueUrls", "ListDeadLetterSourceQueues"),
    ]:
        plain = method(**arguments)
        assert plain[member] == sources[:1000]
        assert "NextToken" not in plain
        first = method(MaxResults=1000, **arguments)
        assert first[member] == sources[:1000]
        last = method(MaxResults=1000, NextToken=first["NextToken"], **arguments)
        assert last[member] == sources[1000:]
        assert "NextToken" not in last
        small = method(MaxResults=1, **arguments)
        # A token can be resumed without requesting another continuation token.
        resumed = method(NextToken=small["NextToken"], **arguments)
        assert resumed[member] == sources[1:]
        assert "NextToken" not in resumed
        for maximum in [None, 1000]:
            data = {"Action": action, "Version": "2012-11-05", **arguments}
            if maximum is not None:
                data["MaxResults"] = maximum
            response = requests.post(endpoint, data=data, timeout=10)
            response.raise_for_status()
            root = ET.fromstring(response.content)
            assert [item.text for item in root.findall(".//s:QueueUrl", NS)] == sources[:1000]
            token = root.findtext(".//s:NextToken", namespaces=NS)
            assert bool(token) == (maximum is not None)
            if token:
                response = requests.post(endpoint, data={**data, "NextToken": token}, timeout=10)
                response.raise_for_status()
                last = ET.fromstring(response.content)
                assert [item.text for item in last.findall(".//s:QueueUrl", NS)] == sources[1000:]
                assert last.find(".//s:NextToken", NS) is None


@pytest.mark.parametrize('sources', [False,True])
@pytest.mark.parametrize('fifo', [False,True])
def test_queue_pages_resume_after_deletion_and_keep_scope_across_restart(emulator,sources,fifo):
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    def client(account='test',region='us-east-1'):
        return boto3.client('sqs',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))
    api=client()
    suffix='.fifo' if fifo else ''
    queue_attrs={'FifoQueue':'true'} if fifo else {}
    dlq=api.create_queue(QueueName='page-target'+suffix,Attributes=queue_attrs)['QueueUrl']
    arn=api.get_queue_attributes(QueueUrl=dlq,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    attrs=dict(queue_attrs)
    if sources:attrs['RedrivePolicy']=json.dumps({'deadLetterTargetArn':arn,'maxReceiveCount':2})
    urls=[api.create_queue(QueueName='page_'+letter+suffix,Attributes=attrs)['QueueUrl'] for letter in 'abcd']
    api.create_queue(QueueName='page-other')
    method=api.list_dead_letter_source_queues if sources else api.list_queues
    args={'QueueUrl':dlq} if sources else {'QueueNamePrefix':'page_'}
    member='queueUrls' if sources else 'QueueUrls'
    first=method(**args,MaxResults=2);assert first[member]==urls[:2]
    token=first['NextToken']
    damaged=json.loads(base64.b64decode(token));damaged['last']='page_\ninvalid'
    with pytest.raises(ClientError) as error:method(**args,MaxResults=1,NextToken=base64.b64encode(json.dumps(damaged).encode()).decode())
    assert error.value.response['Error']['Code']=='InvalidParameterValue'
    api.delete_queue(QueueUrl=urls[1])
    # An insertion before the cursor cannot cause the previously returned queue to repeat.
    inserted=api.create_queue(QueueName='page_aa'+suffix,Attributes=attrs)['QueueUrl']
    api.delete_queue(QueueUrl=urls[0])
    expected=urls[2:]
    response=method(**args,MaxResults=2,NextToken=token)
    assert response[member]==expected and 'NextToken' not in response
    query={'Action':'ListDeadLetterSourceQueues' if sources else 'ListQueues','Version':'2012-11-05',**args,'MaxResults':'2','NextToken':token}
    response=requests.post(endpoint,data=query,timeout=10);response.raise_for_status()
    assert [item.text for item in ET.fromstring(response.content).findall('.//s:QueueUrl',NS)]==expected
    for bad in ['not-a-token','MA==']:
        with pytest.raises(ClientError) as error:method(**args,MaxResults=1,NextToken=bad)
        assert error.value.response['Error']['Code']=='InvalidParameterValue'
    if sources:
        other=api.create_queue(QueueName='other-target'+suffix,Attributes=queue_attrs)['QueueUrl']
        with pytest.raises(ClientError) as error:method(QueueUrl=other,MaxResults=1,NextToken=token)
        assert error.value.response['Error']['Code']=='InvalidParameterValue'
        with pytest.raises(ClientError) as error:api.list_queues(MaxResults=1,NextToken=token)
        assert error.value.response['Error']['Code']=='InvalidParameterValue'
    else:
        for request in [{},{'QueueNamePrefix':'page'}]:
            with pytest.raises(ClientError) as error:method(**request,MaxResults=1,NextToken=token)
            assert error.value.response['Error']['Code']=='InvalidParameterValue'
        for other in [client(region='us-west-2'),client(account='999999999999')]:
            with pytest.raises(ClientError) as error:other.list_queues(**args,MaxResults=1,NextToken=token)
            assert error.value.response['Error']['Code']=='InvalidParameterValue'
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    assert method(**args,MaxResults=1,NextToken=token)[member]==expected[:1]
    assert method(**args,NextToken=token)[member]==expected
    assert method(**args)[member]==[inserted,*expected]


def test_dead_letter_source_index_tracks_live_changes_and_upgrade(emulator):
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=boto3.client('sqs',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))
    targets=[api.create_queue(QueueName='target-'+suffix)['QueueUrl'] for suffix in ['one','two']]
    arns=[api.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn'] for url in targets]
    def policy(index):return json.dumps({'deadLetterTargetArn':arns[index],'maxReceiveCount':2})
    sources=[api.create_queue(QueueName='source-'+suffix,Attributes={'RedrivePolicy':policy(0)})['QueueUrl'] for suffix in ['one','two']]
    assert api.list_dead_letter_source_queues(QueueUrl=targets[0])['queueUrls']==sources
    token=api.list_dead_letter_source_queues(QueueUrl=targets[0],MaxResults=1)['NextToken']
    api.set_queue_attributes(QueueUrl=sources[1],Attributes={'RedrivePolicy':policy(1)})
    assert api.list_dead_letter_source_queues(QueueUrl=targets[0],MaxResults=1,NextToken=token)['queueUrls']==[]
    assert api.list_dead_letter_source_queues(QueueUrl=targets[1])['queueUrls']==sources[1:]
    api.set_queue_attributes(QueueUrl=sources[0],Attributes={'RedrivePolicy':''})
    assert api.list_dead_letter_source_queues(QueueUrl=targets[0])['queueUrls']==[]
    process.terminate();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP INDEX sqs_queues_by_dead_letter')
        # Older databases may retain cleared policies as an empty string.
        db.execute("UPDATE queues SET attributes=json_set(attributes,'$.RedrivePolicy','') WHERE name='source-one'")
    emulator(executable=binary)
    assert api.list_dead_letter_source_queues(QueueUrl=targets[0])['queueUrls']==[]
    assert api.list_dead_letter_source_queues(QueueUrl=targets[1])['queueUrls']==sources[1:]
    assert api.list_queues(QueueNamePrefix='source-')['QueueUrls']==sources
    api.delete_queue(QueueUrl=sources[1])
    assert api.list_dead_letter_source_queues(QueueUrl=targets[1])['queueUrls']==[]
