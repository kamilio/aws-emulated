import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_cloudwatch_metrics import client
from test_cloudwatch_stream_delivery import publish, decode_otel
from test_firehose import objects
from test_sns import client as service
from test_discovered_logs import services


def test_terraform_metric_stream_import_update_restart_and_destroy(emulator, tmp_path):
    lifecycle(emulator,tmp_path)


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_independent_terraform_metric_stream_lifecycle(emulator,tmp_path,services,version):
    lifecycle(emulator,tmp_path,services,version)


def test_current_provider_combined_metric_stream_lifecycle(emulator,tmp_path):
    lifecycle(emulator,tmp_path,version='6.74.0')


def lifecycle(emulator,tmp_path,services=None,version='6.70.0'):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    if services:
        processes={name:services(name)[0] for name in ['s3','firehose','cloudwatch','sts']}
        endpoint=services.endpoints['cloudwatch']
        s3=service(services.endpoints['s3'],'s3')
    else:
        process,endpoint,_=emulator()
        s3=service(endpoint,'s3')
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudwatch-stream', work)
    if version!='6.70.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work,
                                text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    if services:variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    expected = api.get_metric_stream(Name='local-application')
    arn = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['stream_arn']['value']
    assert arn == expected['Arn']
    assert expected['IncludeFilters'] == [{'Namespace': 'Application', 'MetricNames': ['Requests']}]
    assert expected['IncludeLinkedAccountsMetrics'] is True
    bucket = 'terraform-cloudwatch-metrics'
    publish(api, name='Requests')
    first, = objects(s3, bucket)
    record = json.loads(s3.get_object(Bucket=bucket, Key=first['Key'])['Body'].read())
    assert record['metric_name'] == 'Requests' and record['value']['p99'] == 100

    subprocess.run([terraform, 'state', 'rm', 'aws_cloudwatch_metric_stream.app'], cwd=work,
                   check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables,
                             'aws_cloudwatch_metric_stream.app', 'local-application'], cwd=work,
                            capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=metric=Errors', '-var=format=opentelemetry1.0']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    changed = api.get_metric_stream(Name='local-application')
    assert changed['State'] == 'running'
    assert changed['CreationDate'] == expected['CreationDate']
    assert changed['OutputFormat'] == 'opentelemetry1.0'
    assert changed['IncludeFilters'] == [{'Namespace': 'Application', 'MetricNames': ['Errors']}]
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceARN=arn)['Tags']} == {
        'ManagedBy': 'terraform', 'Metric': 'Errors'}
    publish(api, name='Errors')
    second, = [obj for obj in objects(s3, bucket, count=2) if obj['Key'] != first['Key']]
    request, = decode_otel(s3.get_object(Bucket=bucket, Key=second['Key'])['Body'].read(), '1.0.0')
    metric, = request.resource_metrics[0].scope_metrics[0].metrics
    assert metric.name == 'amazonaws.com/Application/Errors' and metric.summary.data_points[0].count == 4
    if services:
        for name,process in processes.items():
            process.kill();process.wait(timeout=10);services(name)
    else:
        process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_metric_streams()['Entries'] == []
    assert s3.list_buckets()['Buckets'] == []
