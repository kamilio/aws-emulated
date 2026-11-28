import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from test_msk_compaction import records, topic_config
from test_msk_configuration_updates import broker_state, complete, update
from test_msk_lifecycle import client
from test_msk_tls import active, settings


@pytest.mark.parametrize(('version', 'module_version'), [('5.100.0', '2.13.1'), ('6.74.0', '3.3.0')])
def test_published_msk_module_compaction_defaults_import_update_drift_restart_and_destroy(emulator, tmp_path, version, module_version):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client('kafka', endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-module', work,
                    ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.70.0', '= ' + version).replace('version = "3.3.0"', 'version = "' + module_version + '"'))
    lock = work / '.terraform.lock.hcl'
    old = lock.read_text()
    lock.write_text(Path(f'tests/terraform/provider-compatibility/{version}.lock.hcl').read_text() + '\n' +
                    old[old.index('provider "registry.terraform.io/hashicorp/random"'):])
    variables = ['-var=endpoint=' + endpoint]
    overrides = {'log.cleanup.policy': 'compact', 'log.segment.bytes': '1048576',
                 'log.cleaner.delete.retention.ms': '60000', 'log.cleaner.min.cleanable.ratio': '0.25'}

    def write_overrides():
        (work / 'compaction.auto.tfvars.json').write_text(json.dumps({'configuration_overrides': overrides}))

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    write_overrides()
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    arn = json.loads(subprocess.check_output([terraform, 'output', '-json', 'cluster_arn'], cwd=work))
    endpoints, _ = active(api, arn)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    admin.create_topics([NewTopic('module-cleanup', num_partitions=1, replication_factor=2)])['module-cleanup'].result(20)
    assert topic_config(admin, 'module-cleanup')['cleanup.policy'] == 'compact'
    assert topic_config(admin, 'module-cleanup')['segment.bytes'] == '1048576'
    producer = Producer(dict(config, **{'acks': 'all'}))
    delivery_errors = []

    def publish(key, value):
        producer.produce('module-cleanup', partition=0, key=key, value=value,
                         on_delivery=lambda error, _: delivery_errors.append(error) if error else None)
        assert producer.flush(15) == 0 and not delivery_errors

    publish(b'created', b'before update')
    pids = broker_state(database)[1]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    cluster_address = 'module.cluster.aws_msk_cluster.this[0]'
    subprocess.run([terraform, 'state', 'rm', cluster_address], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, cluster_address, arn],
                            cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    overrides.update({'log.cleanup.policy': 'compact,delete', 'log.segment.bytes': '2097152',
                      'log.cleaner.delete.retention.ms': '120000', 'log.cleaner.min.cleanable.ratio': '0.5'})
    write_overrides()
    run('apply', '-auto-approve')
    values = topic_config(admin, 'module-cleanup')
    assert set(values['cleanup.policy'].split(',')) == {'compact', 'delete'}
    assert values['segment.bytes'] == '2097152' and values['delete.retention.ms'] == '120000'
    assert float(values['min.cleanable.dirty.ratio']) == .5
    assert broker_state(database)[1] == pids
    publish(b'updated', b'after update')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    # Drift to a different attached configuration, then let the existing module repair it.
    outside = api.create_configuration(Name='outside-terraform', ServerProperties=b'log.cleanup.policy=delete\n')['Arn']
    complete(api, update(api, arn, outside, 1))
    assert topic_config(admin, 'module-cleanup')['cleanup.policy'] == 'delete'
    run('apply', '-auto-approve')
    assert set(topic_config(admin, 'module-cleanup')['cleanup.policy'].split(',')) == {'compact', 'delete'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    del producer, admin
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert active(api, arn)[0]['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    admin = AdminClient(config)
    assert topic_config(admin, 'module-cleanup')['segment.bytes'] == '2097152'
    consumer = Consumer(dict(config, **{'group.id': 'module-compaction', 'enable.auto.commit': False, 'enable.partition.eof': True}))
    try:
        assert records(consumer, 'module-cleanup') == [(b'created', b'before update'), (b'updated', b'after update')]
    finally:
        consumer.close()
    overrides.clear(); write_overrides()
    run('apply', '-auto-approve')
    assert topic_config(admin, 'module-cleanup')['cleanup.policy'] == 'delete'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    del admin
    run('destroy', '-auto-approve')
    api.delete_configuration(Arn=outside)
    assert not api.list_clusters()['ClusterInfoList']
