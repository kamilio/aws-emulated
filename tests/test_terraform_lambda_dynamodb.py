import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_lambda_runtime import client, deployment
from test_lambda_kinesis import settled
from test_lambda_dynamodb import SOURCE, write
from test_dynamodb_streams import records as stream_records
from test_lambda_kinesis_s3 import objects, read
from test_lambda_sqs import receive
from test_sns import client as service
from test_discovered_logs import services


@pytest.mark.parametrize('version,independent',[('6.70.0',False),('5.100.0',True),('6.74.0',True)],ids=['combined-6.70','independent-5.100','independent-6.74'])
def test_terraform_dynamodb_lambda_execution_import_update_restart_destroy(emulator,tmp_path,services,version,independent):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    if independent:
        source_process,_,_=services('dynamodb')
        for destination in ['sqs','sns','s3','logs']:services(destination)
        process,endpoint,database=services('lambda','--docker','/usr/bin/false')
        endpoints=dict(services.endpoints)
    else:
        process,endpoint,database=emulator()
        endpoints={}
    native=independent or os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1'
    api,ddb,sqs=client(endpoint),service(endpoints.get('dynamodb',endpoint),'dynamodb'),service(endpoints.get('sqs',endpoint),'sqs')
    streams=service(endpoints.get('dynamodb',endpoint),'dynamodbstreams')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-dynamodb',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    if independent:
        text=text.replace('python3.11','python3.12')
        (work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':endpoints}))
    main.write_text(text)
    if version!='6.70.0':shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'function.zip').write_bytes(deployment(SOURCE))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=150)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def put(values,label):
        write(ddb,values['stream'],label)
        shard=streams.describe_stream(StreamArn=values['stream_arn'])['StreamDescription']['Shards'][0]['ShardId']
        return stream_records(streams,values['stream_arn'],shard)[-1]['dynamodb']['SequenceNumber']
    def consume(values,label):
        if not native:return
        write(ddb,values['stream'],values['filter_excluded'])
        seq=put(values,label)
        result=receive(sqs,values['audit_url'])
        assert [r['dynamodb']['SequenceNumber'] for r in result['records']]==[seq]
        assert result['version']==values['version']
        settled(database,values['mapping_id'],seq)
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    values=output();consume(values,'created')
    mapping=api.get_event_source_mapping(UUID=values['mapping_id'])
    assert mapping['FunctionArn'].endswith(':live')
    assert len(mapping['FilterCriteria']['Filters'])==1
    assert mapping['BatchSize']==2 and mapping['MaximumBatchingWindowInSeconds']==1
    subprocess.run([terraform,'state','rm','aws_lambda_event_source_mapping.stream'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_lambda_event_source_mapping.stream',values['mapping_id']],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=enabled=false','-var=batch_size=3','-var=window=2','-var=value=staging','-var=retries=2','-var=record_age=120','-var=bisect=true','-var=destination=sns','-var=filter_excluded=skip']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    updated=output();assert updated['version']!=values['version']
    mapping=api.get_event_source_mapping(UUID=updated['mapping_id'])
    assert mapping['State']=='Disabled' and mapping['BatchSize']==3 and mapping['MaximumBatchingWindowInSeconds']==2
    assert ':sns:' in mapping['DestinationConfig']['OnFailure']['Destination']
    assert mapping['BisectBatchOnFunctionError'] is True
    assert mapping['MaximumRetryAttempts']==2 and mapping['MaximumRecordAgeInSeconds']==120
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags']=={'Environment':'local','Team':'staging'}
    if native:pending=put(updated,'waiting-for-enable')
    process.kill();process.wait(timeout=10)
    if independent:
        source_process.kill();source_process.wait(timeout=10);services('dynamodb')
        services('lambda','--docker','/usr/bin/false')
    else:emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=enabled=true'
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    if native:
        result=receive(sqs,updated['audit_url'])
        assert [r['dynamodb']['SequenceNumber'] for r in result['records']]==[pending]
        assert result['version']==updated['version']
        settled(database,updated['mapping_id'],pending)
    consume(updated,'after-restart')
    if native:
        variables+=['-var=mode=poison','-var=retries=0']
        run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
        current=output()
        bad=put(current,'poison');good=put(current,'healthy')
        for ids in [[bad,good],[bad],[good]]:
            result=receive(sqs,current['audit_url'])
            assert [r['dynamodb']['SequenceNumber'] for r in result['records']]==ids
            assert result['version']==current['version']
        record=receive(sqs,current['dead_url'])
        assert record['requestContext']['condition']=='RetryAttemptsExhausted'
        assert record['DDBStreamBatchInfo']['startSequenceNumber']==record['DDBStreamBatchInfo']['endSequenceNumber']==bad
        settled(database,current['mapping_id'],good)
        variables+=['-var=destination=s3']
        run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
        ddb.delete_item(TableName=current['stream'],Key={'pk':{'S':'poison'}})
        bad=stream_records(streams,current['stream_arn'],streams.describe_stream(StreamArn=current['stream_arn'])['StreamDescription']['Shards'][0]['ShardId'])[-1]['dynamodb']['SequenceNumber']
        invoked=receive(sqs,current['audit_url'])
        s3=service(endpoints.get('s3',endpoint),'s3');obj=objects(s3,current['dead_bucket'])[0]
        record,response=read(s3,current['dead_bucket'],obj)
        assert json.loads(record['payload'])=={'Records':invoked['records']}
        assert record['DDBStreamBatchInfo']['startSequenceNumber']==bad
        assert response['VersionId']!='null'
        settled(database,current['mapping_id'],bad)

    variables+=['-var=filter_enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert 'FilterCriteria' not in api.get_event_source_mapping(UUID=updated['mapping_id'])
    if native:
        ddb.delete_item(TableName=updated['stream'],Key={'pk':{'S':updated['filter_excluded']}})
        seq=stream_records(streams,updated['stream_arn'],streams.describe_stream(StreamArn=updated['stream_arn'])['StreamDescription']['Shards'][0]['ShardId'])[-1]['dynamodb']['SequenceNumber']
        assert [r['dynamodb']['SequenceNumber'] for r in receive(sqs,updated['audit_url'])['records']]==[seq]
        settled(database,updated['mapping_id'],seq)

    run('destroy','-auto-approve')
    assert api.list_event_source_mappings()['EventSourceMappings']==[]
    assert api.list_functions()['Functions']==[]
    assert ddb.list_tables()['TableNames']==[]
    assert sqs.list_queues().get('QueueUrls',[])==[]

    assert service(endpoints.get('sns',endpoint),'sns').list_topics()['Topics']==[]
    assert service(endpoints.get('s3',endpoint),'s3').list_buckets()['Buckets']==[]
