import json
import os
import shutil
import subprocess
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from test_lambda_runtime import client, deployment
from test_lambda_async import sqs_client
from test_lambda_msk import SOURCE, settled, values
from test_lambda_sqs import receive
from test_msk_lifecycle import client as service, wait_active


def test_terraform_msk_mapping_delivery_import_update_restart_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    process, endpoint, database = emulator()
    api, sqs, kafka = client(endpoint), sqs_client(endpoint), service('kafka', endpoint)
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-msk', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    (work/'function.zip').write_bytes(deployment(SOURCE))
    variables = ['-var=endpoint='+endpoint]
    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=150)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    def output(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def produce(data, bodies):
        producer = Producer({'bootstrap.servers': data['bootstrap']})
        for body in bodies: producer.produce('lambda-source', partition=0, value=body)
        assert producer.flush(10) == 0
    run('init', '-lockfile=readonly', variable=False); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    data = output()
    admin = AdminClient({'bootstrap.servers': data['bootstrap']})
    admin.create_topics([NewTopic('lambda-source', num_partitions=1, replication_factor=1)])['lambda-source'].result(15)
    native = os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1'
    if native:
        produce(data, [b'{"action":"drop"}', b'{"action":"development"}'])
        assert values(receive(sqs, data['audit_url'])) == [b'{"action":"development"}']
        settled(database, data['mapping_id'], {0: 2})
    subprocess.run([terraform, 'state', 'rm', 'aws_lambda_event_source_mapping.kafka'], cwd=work, capture_output=True, check=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_lambda_event_source_mapping.kafka', data['mapping_id']], cwd=work, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, result.stdout+result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=enabled=false', '-var=batch_size=3', '-var=window=2', '-var=value=staging']
    run('apply', '-auto-approve'); assert 'No changes' in run('plan', '-detailed-exitcode')
    item = api.get_event_source_mapping(UUID=data['mapping_id'])
    assert item['State'] == 'Disabled' and item['BatchSize'] == 3 and item['MaximumBatchingWindowInSeconds'] == 2
    assert api.list_tags(Resource=item['EventSourceMappingArn'])['Tags'] == {'Environment':'local', 'Team':'staging'}
    if native: produce(data, [b'{"action":"development"}', b'{"action":"staging"}'])
    process.kill(); process.wait(timeout=15); emulator(); wait_active(kafka, data['cluster_arn'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables[1] = '-var=enabled=true'
    run('apply', '-auto-approve'); assert 'No changes' in run('plan', '-detailed-exitcode')
    if native:
        assert values(receive(sqs, data['audit_url'])) == [b'{"action":"staging"}']
        settled(database, data['mapping_id'], {0: 4})
    variables += ['-var=filter_enabled=false']
    run('apply', '-auto-approve'); assert 'No changes' in run('plan', '-detailed-exitcode')
    assert 'FilterCriteria' not in api.get_event_source_mapping(UUID=data['mapping_id'])
    if native:
        produce(data, [b'plain bytes'])
        assert values(receive(sqs, data['audit_url'])) == [b'plain bytes']
        settled(database, data['mapping_id'], {0: 5})
    run('destroy', '-auto-approve')
    assert api.list_event_source_mappings()['EventSourceMappings'] == []
    assert api.list_functions()['Functions'] == []
    assert kafka.list_clusters()['ClusterInfoList'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
