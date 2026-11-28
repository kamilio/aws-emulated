import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_lambda_runtime import client, deployment
from test_lambda_kinesis import settled, write
from test_lambda_kinesis_bisection import POISON
from test_lambda_kinesis_s3 import objects, read
from test_lambda_sqs import receive
from test_sns import client as service


@pytest.mark.parametrize('version,consumer',[('6.70.0',False),('5.100.0',True),('6.74.0',True)])
def test_terraform_kinesis_lambda_execution_import_update_reshard_restart_destroy(emulator,tmp_path,version,consumer):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,database=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_EFO_BINARY"))
    api,kinesis,sqs=client(endpoint),service(endpoint,'kinesis'),service(endpoint,'sqs')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-kinesis',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    if consumer:text=text.replace('variable "consumer_name" { default = null }','variable "consumer_name" { default = "application" }')
    main.write_text(text)
    if version!='6.70.0':shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'function.zip').write_bytes(deployment(POISON))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if variable else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=150)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def consume(values,label):
        if os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1':return
        kinesis.put_record(StreamName=values['stream'],PartitionKey=values['filter_excluded'],Data=b'filtered-out')
        seq=write(kinesis,values['stream'],label.encode())
        result=receive(sqs,values['audit_url'])
        assert [r['kinesis']['sequenceNumber'] for r in result['records']]==[seq]
        assert result['version']==values['version']
        settled(database,values['mapping_id'],seq)
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    values=output();consume(values,'created')
    mapping=api.get_event_source_mapping(UUID=values['mapping_id'])
    if consumer:
        assert mapping['EventSourceArn']==values['consumer_arn']
        subprocess.run([terraform,'state','rm','aws_kinesis_stream_consumer.source[0]'],cwd=work,capture_output=True,check=True)
        run('import','aws_kinesis_stream_consumer.source[0]',values['consumer_arn'])
        assert 'No changes' in run('plan','-detailed-exitcode')
    assert mapping['FunctionArn'].endswith(':live')
    assert len(mapping['FilterCriteria']['Filters'])==1
    assert mapping['BatchSize']==2 and mapping['MaximumBatchingWindowInSeconds']==1
    subprocess.run([terraform,'state','rm','aws_lambda_event_source_mapping.stream'],cwd=work,capture_output=True,check=True)
    run('import','aws_lambda_event_source_mapping.stream',values['mapping_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=enabled=false','-var=batch_size=3','-var=window=2','-var=value=staging','-var=shards=2','-var=retries=2','-var=record_age=120','-var=bisect=true','-var=destination=sns','-var=filter_excluded=skip']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    updated=output();assert updated['version']!=values['version']
    mapping=api.get_event_source_mapping(UUID=updated['mapping_id'])
    assert mapping['State']=='Disabled' and mapping['BatchSize']==3 and mapping['MaximumBatchingWindowInSeconds']==2
    assert ':sns:' in mapping['DestinationConfig']['OnFailure']['Destination']
    assert mapping['BisectBatchOnFunctionError'] is True
    assert mapping['MaximumRetryAttempts']==2 and mapping['MaximumRecordAgeInSeconds']==120
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags']=={'Environment':'local','Team':'staging'}
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':pending=write(kinesis,updated['stream'],b'waiting-for-enable')
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_EFO_BINARY"))
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=enabled=true'
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':
        result=receive(sqs,updated['audit_url'])
        assert [r['kinesis']['sequenceNumber'] for r in result['records']]==[pending]
        assert result['version']==updated['version']
        settled(database,updated['mapping_id'],pending)
    consume(updated,'after-restart-and-reshard')
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':
        variables+=['-var=mode=poison','-var=retries=0']
        run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
        current=output()
        bad=write(kinesis,current['stream'],b'poison');good=write(kinesis,current['stream'],b'healthy')
        for ids in [[bad,good],[bad],[good]]:
            result=receive(sqs,current['audit_url'])
            assert [r['kinesis']['sequenceNumber'] for r in result['records']]==ids
            assert result['version']==current['version']
        record=receive(sqs,current['dead_url'])
        assert record['requestContext']['condition']=='RetryAttemptsExhausted'
        assert record['KinesisBatchInfo']['startSequenceNumber']==record['KinesisBatchInfo']['endSequenceNumber']==bad
        settled(database,current['mapping_id'],good)
        variables+=['-var=destination=s3']
        run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
        bad=write(kinesis,current['stream'],b'poison')
        invoked=receive(sqs,current['audit_url'])
        s3=service(endpoint,'s3');obj=objects(s3,current['dead_bucket'])[0]
        record,response=read(s3,current['dead_bucket'],obj)
        assert json.loads(record['payload'])=={'Records':invoked['records']}
        assert record['KinesisBatchInfo']['startSequenceNumber']==bad
        assert response['VersionId']!='null'
        settled(database,current['mapping_id'],bad)

    variables+=['-var=filter_enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert 'FilterCriteria' not in api.get_event_source_mapping(UUID=updated['mapping_id'])
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':
        seq=kinesis.put_record(StreamName=updated['stream'],PartitionKey=updated['filter_excluded'],Data=b'no-longer-filtered')['SequenceNumber']
        assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,updated['audit_url'])['records']]==[seq]
        settled(database,updated['mapping_id'],seq)

    run('destroy','-auto-approve')
    assert api.list_event_source_mappings()['EventSourceMappings']==[]
    assert api.list_functions()['Functions']==[]
    assert kinesis.list_streams()['StreamNames']==[]
    assert sqs.list_queues().get('QueueUrls',[])==[]

    assert service(endpoint,'sns').list_topics()['Topics']==[]
    assert service(endpoint,'s3').list_buckets()['Buckets']==[]
