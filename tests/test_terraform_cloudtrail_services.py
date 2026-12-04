import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services, until
from test_sns import client
from test_cloudtrail import delivered, event
from test_cloudtrail_logs import captured
from test_servicediscovery import client as cloudmap


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_dedicated_service_terraform_audit_lifecycle(services,tmp_path,version):
    processes={};apis={}
    for service in ['cloudtrail','logs','s3','iam','kinesis','firehose','servicediscovery']:
        process,endpoint,_=services(service);processes[service]=process
        apis[service]=cloudmap(endpoint) if service=='servicediscovery' else client(endpoint,service)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudtrail-services',work)
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables={'endpoints':services.endpoints};terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags=[] if args[0]=='state' else ['-input=false','-no-color']
        result=subprocess.run([terraform,args[0],*flags,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    audit=apis['cloudtrail'];logs=apis['logs'];s3=apis['s3'];kinesis=apis['kinesis'];firehose=apis['firehose']
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    def audited(operation,source):
        records=until(lambda:[e for e in event(audit,operation) if e['eventSource']==source+'.amazonaws.com' and not e.get('errorCode')])
        ids={records[0]['eventID']}
        until(lambda:any(e['eventID'] in ids for _,e in delivered(s3,'terraform-service-audit',operation)))
        until(lambda:any(e['eventID'] in ids for e in captured(logs,'/aws/cloudtrail/services')))
        assert all(e['sourceIPAddress']=='127.0.0.1' and e['requestID'] for e in records)
        assert all(e['requestParameters'] is None and e['responseElements'] is None for e in records)
    for operation,source in [('CreateStream','kinesis'),('CreateDeliveryStream','firehose'),('CreateHttpNamespace','servicediscovery')]:audited(operation,source)
    kinesis.put_record(StreamName='terraform-audited-stream',PartitionKey='one',Data=b'private-kinesis-data')
    shard=kinesis.list_shards(StreamName='terraform-audited-stream')['Shards'][0]['ShardId']
    iterator=kinesis.get_shard_iterator(StreamName='terraform-audited-stream',ShardId=shard,ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    assert kinesis.get_records(ShardIterator=iterator)['Records'][0]['Data']==b'private-kinesis-data'
    firehose.put_record(DeliveryStreamName='terraform-audited-firehose',Record={'Data':b'private-firehose-data'})
    items=until(lambda:s3.list_objects_v2(Bucket='terraform-service-records').get('Contents'))
    assert s3.get_object(Bucket='terraform-service-records',Key=items[0]['Key'])['Body'].read()==b'private-firehose-data'
    assert items[0]['Key'].startswith('one/')
    assert 'No changes' in run('plan','-detailed-exitcode')
    ns=apis['servicediscovery'].list_namespaces()['Namespaces'][0]['Id']
    arn=firehose.describe_delivery_stream(DeliveryStreamName='terraform-audited-firehose')['DeliveryStreamDescription']['DeliveryStreamARN']
    for resource,identity in [('aws_kinesis_stream.app','terraform-audited-stream'),('aws_kinesis_firehose_delivery_stream.app',arn),('aws_service_discovery_http_namespace.app',ns)]:
        run('state','rm',resource);run('import',resource,identity)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables['revision']='two';run('apply','-auto-approve')
    for operation,source in [('AddTagsToStream','kinesis'),('UpdateDestination','firehose'),('DeleteNamespace','servicediscovery')]:audited(operation,source)
    # The provider replaces HTTP namespaces when their description changes.
    current=apis['servicediscovery'].list_namespaces()['Namespaces'][0]
    assert current['Id']!=ns and current['Description']=='two'
    assert len(event(audit,'CreateHttpNamespace'))==2
    audited('CreateHttpNamespace','servicediscovery')
    for process in processes.values():process.kill();process.wait(timeout=10)
    for service in processes:services(service)
    assert 'No changes' in run('plan','-detailed-exitcode')
    output=json.dumps(captured(logs,'/aws/cloudtrail/services'))
    assert 'private-kinesis-data' not in output and 'private-firehose-data' not in output
    assert not any(e['eventName'] in {'PutRecord','PutRecords','PutRecordBatch','GetRecords','GetShardIterator'} for e in captured(logs,'/aws/cloudtrail/services'))
    run('destroy','-auto-approve')
    assert audit.list_trails()['Trails']==[] and kinesis.list_streams()['StreamNames']==[]
    assert firehose.list_delivery_streams()['DeliveryStreamNames']==[]
    assert apis['servicediscovery'].list_namespaces()['Namespaces']==[]
    assert s3.list_buckets()['Buckets']==[] and logs.describe_log_groups()['logGroups']==[]
