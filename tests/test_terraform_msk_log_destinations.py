import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_rds import client
from test_discovered_logs import services
from test_service_discovery import publish
from test_msk_discovered_logs import arguments
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state
from test_msk_log_destinations import append, wait_s3


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_s3_firehose_logging_import_update_restart_and_destroy(emulator,tmp_path,version):
    lifecycle(emulator, tmp_path, version)


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_independent_log_destinations_import_update_restart_destroy(emulator, tmp_path, version, services):
    lifecycle(emulator, tmp_path, version, services)


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_local_log_destinations_with_independent_kms(emulator, tmp_path, version, services):
    lifecycle(emulator, tmp_path, version, services, independent_kms=True)


def lifecycle(emulator, tmp_path, version, services=None, independent_kms=False):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    processes = {}
    if independent_kms:
        for service in ['ec2', 'kms', 'logs', 'iam', 'sts']:
            processes[service]=services(service)[0]
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
        services.endpoints.update(dict.fromkeys(['kafka','s3','firehose'],endpoint))
        publish(tmp_path,services.endpoints);endpoints=services.endpoints
    elif services:
        for service in ['ec2', 'kafka', 's3', 'firehose', 'logs', 'iam', 'sts']:
            process, endpoint, database = services(service, *(arguments() if service == 'kafka' else []))
            processes[service] = process
            if service == 'kafka': kafka_database = database
        database = kafka_database
        endpoints = services.endpoints
    else:
        process, endpoint, database = emulator(executable=binary)
        endpoints = dict.fromkeys(['kafka', 's3', 'firehose'], endpoint)
    api = client(endpoints['kafka'], 'kafka'); s3 = client(endpoints['s3'], 's3')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/msk-tls',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';source=main.read_text().replace('= 6.70.0','= '+version)
    source=source.replace('  endpoints {','  endpoints {\n    s3 = lookup(var.service_endpoints, "s3", var.endpoint)\n    firehose = lookup(var.service_endpoints, "firehose", var.endpoint)\n    iam = lookup(var.service_endpoints, "iam", var.endpoint)\n    kms = lookup(var.service_endpoints, "kms", var.endpoint)')
    source=source.replace('  skip_requesting_account_id  = true','  skip_requesting_account_id  = true\n  s3_use_path_style = true')
    source=source.replace('  tags = { Environment = var.environment }','''  depends_on = [aws_s3_bucket_server_side_encryption_configuration.logs]
  logging_info {
    broker_logs {
      s3 {
        enabled = var.logging_enabled
        bucket = aws_s3_bucket.direct.id
        prefix = var.log_prefix
      }
      firehose {
        enabled = var.logging_enabled
        delivery_stream = aws_kinesis_firehose_delivery_stream.logs.name
      }
    }
  }
  tags = { Environment = var.environment }''')
    main.write_text(source)
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'logging.tf').write_text('''variable "log_prefix" { default = "initial" }
variable "logging_enabled" { default = true }
variable "encrypt_logs" { default = false }
resource "aws_kms_key" "logs" {
  count                   = var.encrypt_logs ? 1 : 0
  description             = "MSK logs: ${var.log_prefix}"
  deletion_window_in_days = 7
}
resource "aws_s3_bucket_server_side_encryption_configuration" "logs" {
  for_each = var.encrypt_logs ? { direct = aws_s3_bucket.direct.id, forwarded = aws_s3_bucket.forwarded.id } : {}
  bucket   = each.value
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.logs[0].arn
    }
  }
}
output "log_key_arn" { value = try(aws_kms_key.logs[0].arn, null) }
resource "aws_s3_bucket" "direct" {
  bucket = "broker-direct"
  force_destroy = true
}
resource "aws_s3_bucket" "forwarded" {
  bucket = "broker-firehose"
  force_destroy = true
}
resource "aws_iam_role" "delivery" {
  name = "msk-firehose"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "firehose.amazonaws.com" } }] })
}
resource "aws_iam_role_policy" "delivery" {
  role = aws_iam_role.delivery.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(
    [{ Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:PutObject"], Effect = "Allow", Resource = [aws_s3_bucket.forwarded.arn, "${aws_s3_bucket.forwarded.arn}/*"] }],
    var.encrypt_logs ? [{ Action = ["kms:GenerateDataKey", "kms:Decrypt"], Effect = "Allow", Resource = [aws_kms_key.logs[0].arn] }] : []
  ) })
}
resource "aws_kinesis_firehose_delivery_stream" "logs" {
  name = "terraform-broker-logs"
  destination = "extended_s3"
  extended_s3_configuration {
    role_arn = aws_iam_role.delivery.arn
    bucket_arn = aws_s3_bucket.forwarded.arn
    buffering_size = 1
    buffering_interval = 1
    prefix = "forwarded/"
  }
  tags = { LogDeliveryEnabled = "true" }
}
''')
    variables=['-var=endpoint='+endpoint,'-var=log_prefix=initial','-var=logging_enabled=true']
    if services: variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    if independent_kms:variables.append('-var=encrypt_logs=true')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    output=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work));arn=output['cluster_arn']['value']
    brokers,info=active(api,arn)
    assert info['LoggingInfo']['BrokerLogs']['S3']['Prefix']=='initial'
    config=settings(brokers['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'logged-terraform',b'Terraform native logging')
    original=broker_state(database)
    append(database,arn,b'from Terraform logging\n')
    for bucket in ['broker-direct','broker-firehose']:
        objects=wait_s3(s3,bucket,b'from Terraform logging\n')
        if independent_kms:
            key,= [key for key,body in objects.items() if b'from Terraform logging\n' in body]
            assert s3.head_object(Bucket=bucket,Key=key)['SSEKMSKeyId']==output['log_key_arn']['value']
    if independent_kms:
        for name,bucket in [('direct','broker-direct'),('forwarded','broker-firehose')]:
            address=f'aws_s3_bucket_server_side_encryption_configuration.logs["{name}"]'
            subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
            run('import',address,bucket)
            assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_msk_cluster.app'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_msk_cluster.app',arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=log_prefix=changed';run('apply','-auto-approve')
    assert broker_state(database)==original
    append(database,arn,b'new Terraform prefix\n');wait_s3(s3,'broker-direct',b'new Terraform prefix\n',prefix='changed/')
    assert 'No changes' in run('plan','-detailed-exitcode')
    if independent_kms:
        process.kill();process.wait(timeout=15)
        for service,child in processes.items():
            child.kill();child.wait(timeout=15);services(service)
        emulator(executable=binary)
    elif services:
        for service, process in processes.items():
            process.kill(); process.wait(timeout=15)
            services(service, *(arguments() if service == 'kafka' else []))
    else:
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
    active(api, arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    append(database,arn,b'after Terraform restart\n')
    for bucket in ['broker-direct','broker-firehose']:wait_s3(s3,bucket,b'after Terraform restart\n')
    variables[2]='-var=logging_enabled=false';run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert not api.describe_cluster(ClusterArn=arn)['ClusterInfo']['LoggingInfo']['BrokerLogs']['S3']['Enabled']
    run('destroy','-auto-approve')
    assert not api.list_clusters()['ClusterInfoList']
    assert not s3.list_buckets()['Buckets']
    assert not client(endpoints['firehose'],'firehose').list_delivery_streams()['DeliveryStreamNames']
