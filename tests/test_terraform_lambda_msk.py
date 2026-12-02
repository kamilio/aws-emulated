import json
import os
import shutil
import subprocess

import pytest
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from test_lambda_runtime import client, deployment
from test_lambda_async import sqs_client
from test_lambda_msk import SOURCE, settled, values
from test_lambda_sqs import receive
from test_msk_lifecycle import client as service
from test_msk_tls import active
from test_discovered_logs import services
from test_msk_discovered_logs import start


@pytest.mark.parametrize("scram", [False, True])
@pytest.mark.parametrize("independent", [False, True], ids=["combined", "independent"])
@pytest.mark.parametrize("version", ["6.74.0", "5.100.0"])
def test_terraform_msk_mapping_delivery_import_update_restart_destroy(emulator, tmp_path, scram, independent, version, services):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    binary=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY')
    if independent:
        if scram:
            services('kms');services('secretsmanager')
        services('logs');_,qe,_=services('sqs')
        kp,ke,broker_database=start(services)
        process,endpoint,database=services('lambda','--docker','/usr/bin/false')
        api,sqs,kafka=client(endpoint),sqs_client(qe),service('kafka',ke)
    else:
        process, endpoint, database = emulator(executable=binary)
        broker_database=database
        api, sqs, kafka = client(endpoint), sqs_client(endpoint), service('kafka', endpoint)
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-msk', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    if independent:
        text=text.replace('python3.11','python3.12')
        (work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':services.endpoints}))
    main.write_text(text)
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    (work/'function.zip').write_bytes(deployment(SOURCE))
    variables = ['-var=endpoint='+endpoint]
    password = 'terraform-scram-password'
    def config(data):
        if not scram: return {'bootstrap.servers':data['bootstrap']}
        from test_msk_scram import authenticated
        return authenticated({'BootstrapBrokerStringSaslScram':data['bootstrap']}, broker_database, username='terraform', password=password)
    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=150)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    def output(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def produce(data, bodies):
        producer = Producer(config(data))
        for body in bodies: producer.produce('lambda-source', partition=0, value=body)
        assert producer.flush(10) == 0
    if scram: variables += ['-var=scram=true']
    run('init', '-lockfile=readonly', variable=False); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    data = output()
    admin = AdminClient(config(data))
    admin.create_topics([NewTopic('lambda-source', num_partitions=1, replication_factor=1)])['lambda-source'].result(15)
    native = independent or os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1'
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
    if scram:
        password = 'terraform-rotated-password'
        variables += ['-var=password='+password]
        run('apply', '-auto-approve'); assert 'No changes' in run('plan', '-detailed-exitcode')
        from test_msk_scram import wait_access
        wait_access(config(data))
    if native: produce(data, [b'{"action":"development"}', b'{"action":"staging"}'])
    process.kill(); process.wait(timeout=15)
    if independent:
        services('lambda','--docker','/usr/bin/false')
        kp.kill();kp.wait(timeout=15);start(services)
    else:emulator(executable=binary)
    active(kafka, data['cluster_arn'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables[variables.index('-var=enabled=false')] = '-var=enabled=true'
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
