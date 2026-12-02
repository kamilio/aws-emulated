import collections
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from confluent_kafka import Producer
from test_firehose import description
from test_firehose_msk import start
from test_msk_iam import oauth_config
from test_msk_tls import active
from test_msk_metrics import wait
from test_rds import client
from test_discovered_logs import services
from test_msk_discovered_logs import arguments


@pytest.mark.parametrize('version',['6.70.0','6.74.0'])
def test_terraform_msk_topic_firehose_s3_pipeline_import_update_restart_and_destroy(emulator,tmp_path,version):
    lifecycle(emulator, tmp_path, version)


def test_terraform_independent_msk_source_import_update_restart_destroy(emulator, tmp_path, services):
    lifecycle(emulator, tmp_path, '6.74.0', services)


def lifecycle(emulator, tmp_path, version, services=None):
    processes = {}
    if services:
        for service in ['ec2', 'kafka', 's3', 'firehose', 'iam', 'sts']:
            process, endpoint, database = services(service, *(arguments() if service == 'kafka' else []))
            processes[service] = process
            if service == 'kafka': kafka_database = database
        database = kafka_database
        endpoints = services.endpoints
    else:
        process, endpoint, database = start(emulator)
        endpoints = dict.fromkeys(['ec2', 'kafka', 's3', 'firehose', 'iam', 'sts'], endpoint)
    kafka = client(endpoints['kafka'], 'kafka'); s3 = client(endpoints['s3'], 's3'); firehose = client(endpoints['firehose'], 'firehose')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/msk-tls',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    text=text.replace('  endpoints {','  s3_use_path_style = true\n  endpoints {\n    s3 = lookup(var.service_endpoints, "s3", var.endpoint)\n    firehose = lookup(var.service_endpoints, "firehose", var.endpoint)\n    iam = lookup(var.service_endpoints, "iam", var.endpoint)')
    text=text.replace('  cluster_name           =','  client_authentication {\n    sasl { iam = true }\n  }\n  cluster_name           =')
    main.write_text(text)
    if version!='6.70.0':shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'pipeline.tf').write_text('''variable "partitions" { default = 2 }
resource "aws_msk_topic" "records" {
  name = "records"
  cluster_arn = aws_msk_cluster.app.arn
  partition_count = var.partitions
  replication_factor = 2
}
resource "aws_s3_bucket" "events" {
  bucket = "terraform-msk-pipeline"
  force_destroy = true
}
resource "aws_iam_role" "delivery" {
  name = "terraform-msk-firehose"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "firehose.amazonaws.com" } }] })
}
resource "aws_kinesis_firehose_delivery_stream" "events" {
  name = "terraform-msk-events"
  destination = "extended_s3"
  msk_source_configuration {
    msk_cluster_arn = aws_msk_cluster.app.arn
    topic_name = aws_msk_topic.records.name
    read_from_timestamp = "1970-01-01T00:00:00Z"
    authentication_configuration {
      connectivity = "PRIVATE"
      role_arn = aws_iam_role.delivery.arn
    }
  }
  extended_s3_configuration {
    bucket_arn = aws_s3_bucket.events.arn
    role_arn = aws_iam_role.delivery.arn
    buffering_size = 1
    buffering_interval = 1
    compression_format = "GZIP"
    prefix = "${var.environment}/"
  }
  tags = { Environment = var.environment }
}
output "stream_arn" { value = aws_kinesis_firehose_delivery_stream.events.arn }
''')
    variables=['-var=endpoint='+endpoint,'-var=environment=development','-var=partitions=2']
    if services: variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    output=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work));arn=output['cluster_arn']['value']
    endpoints,_=active(kafka,arn);config=oauth_config(endpoints,database)
    def send(value,partition=0):
        producer=Producer(config);errors=[];producer.produce('records',partition=partition,value=value,on_delivery=lambda e,_:errors.append(e) if e else None)
        assert producer.flush(15)==0 and not errors
    def records(prefix):
        return b''.join(gzip.decompress(s3.get_object(Bucket='terraform-msk-pipeline',Key=o['Key'])['Body'].read()) for o in s3.list_objects_v2(Bucket='terraform-msk-pipeline',Prefix=prefix).get('Contents',[])).splitlines()
    send(b'initial pipeline\n');wait(lambda:records('development/')==[b'initial pipeline'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_kinesis_firehose_delivery_stream.events'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_kinesis_firehose_delivery_stream.events',output['stream_arn']['value'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=environment=staging';variables[2]='-var=partitions=4';run('apply','-auto-approve')
    send(b'new partition\n',3);wait(lambda:records('staging/')==[b'new partition'])
    if services:
        for service, process in processes.items():
            process.kill(); process.wait(timeout=15)
            services(service, *(arguments() if service == 'kafka' else []))
    else:
        process.kill(); process.wait(timeout=15); start(emulator)
    active(kafka, arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    send(b'after restart\n');wait(lambda:collections.Counter(records('staging/'))==collections.Counter([b'new partition',b'after restart']))
    assert records('development/')==[b'initial pipeline']
    assert description(firehose,'terraform-msk-events')['Source']['MSKSourceDescription']['TopicName']=='records'
    run('destroy','-auto-approve')
    assert not firehose.list_delivery_streams()['DeliveryStreamNames'] and not kafka.list_clusters()['ClusterInfoList']


def test_provider_5_msk_source_without_timestamp_import_and_restart(emulator,tmp_path):
    provider5_lifecycle(emulator, tmp_path)


def test_provider_5_independent_msk_source_import_update_restart_destroy(emulator, tmp_path, services):
    provider5_lifecycle(emulator, tmp_path, services)


def provider5_lifecycle(emulator, tmp_path, services=None):
    from test_msk_iam import create as iam_cluster
    from test_firehose_msk import produce
    processes = {}
    if services:
        for service in ['ec2', 'kafka', 's3', 'firehose', 'iam', 'sts']:
            process, endpoint, database = services(service, *(arguments() if service == 'kafka' else []))
            processes[service] = process
            if service == 'kafka': kafka_database = database
        database = kafka_database
        destinations = services.endpoints
    else:
        process, endpoint, database = start(emulator)
        destinations = dict.fromkeys(['ec2', 'kafka', 's3', 'firehose', 'iam', 'sts'], endpoint)
    kafka, arn = iam_cluster(destinations['kafka'], ec2_endpoint=destinations['ec2']); endpoints, _ = active(kafka, arn)
    kafka.create_topic(ClusterArn=arn,TopicName='records',PartitionCount=2,ReplicationFactor=2)
    config=oauth_config(endpoints,database);produce(config,b'before source activation\n')
    s3=client(destinations['s3'],'s3');firehose=client(destinations['firehose'],'firehose')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/firehose',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    shutil.copyfile('tests/terraform/provider-compatibility/5.100.0.lock.hcl',work/'.terraform.lock.hcl')
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= 5.100.0')
    text+='\nvariable "cluster_arn" { type = string }\n'
    begin=text.index('  dynamic "kinesis_source_configuration" {');end=text.index('  extended_s3_configuration {',begin)
    text=text[:begin]+'''  msk_source_configuration {
    msk_cluster_arn = var.cluster_arn
    topic_name = "records"
    authentication_configuration {
      connectivity = "PRIVATE"
      role_arn = aws_iam_role.delivery.arn
    }
  }
'''+text[end:];main.write_text(text)
    variables=['-var=endpoint='+endpoint,'-var=cluster_arn='+arn]
    if services: variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def records(prefix):
        return b''.join(gzip.decompress(s3.get_object(Bucket='terraform-firehose-events',Key=o['Key'])['Body'].read()) for o in s3.list_objects_v2(Bucket='terraform-firehose-events',Prefix=prefix).get('Contents',[]))
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    produce(config,b'provider 5\n');wait(lambda:records('development/')==b'provider 5\n')
    assert 'ReadFromTimestamp' not in description(firehose,'terraform-events')['Source']['MSKSourceDescription']
    assert 'No changes' in run('plan','-detailed-exitcode')
    stream_arn=description(firehose,'terraform-events')['DeliveryStreamARN']
    subprocess.check_call([terraform,'state','rm','aws_kinesis_firehose_delivery_stream.events'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_kinesis_firehose_delivery_stream.events',stream_arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging'];run('apply','-auto-approve')
    if services:
        for service, process in processes.items():
            process.kill(); process.wait(timeout=15)
            services(service, *(arguments() if service == 'kafka' else []))
    else:
        process.kill(); process.wait(timeout=15); start(emulator)
    active(kafka, arn)
    produce(config,b'after restart\n');wait(lambda:records('staging/')==b'after restart\n')
    assert records('development/')==b'provider 5\n'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert not firehose.list_delivery_streams()['DeliveryStreamNames']
    kafka.delete_cluster(ClusterArn=arn)
