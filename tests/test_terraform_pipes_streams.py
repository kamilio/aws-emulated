"""Terraform stream Pipes lifecycles across five independent Rust services."""
import json
import shutil
import sqlite3
import subprocess
import uuid
from pathlib import Path

import pytest

from test_discovered_logs import services
from test_pipes import client, receive, until


@pytest.mark.parametrize('provider', ['5.100.0', '6.74.0'])
def test_independent_stream_pipes_lifecycle(services, tmp_path, provider):
    processes = {service: services(service)[0] for service in ['pipes', 'kinesis', 'dynamodb', 'sqs', 'sts']}
    apis = {service: client(endpoint, service) for service, endpoint in services.endpoints.items()}
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/pipes-streams', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('6.74.0', provider))
    variables = ['-var=endpoints=' + json.dumps(services.endpoints)]
    def run(command, *args):
        result = subprocess.run([terraform, command, '-input=false', '-no-color', *([] if command == 'init' else variables), *args],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def deliver(revision):
        values = output(); value = str(uuid.uuid4())
        for kind in ['drop', 'keep']:
            apis['kinesis'].put_record(StreamName=values['kinesis'], PartitionKey=value, Data=json.dumps({'kind': kind, 'value': value}).encode())
            apis['dynamodb'].put_item(TableName=values['dynamodb'], Item={'pk': {'S': kind + value if kind == 'drop' else value}, 'kind': {'S': kind}})
        for url in values['targets'].values():
            assert [json.loads(m['Body']) for m in receive(apis['sqs'], url)] == [{'revision': revision, 'value': value}]
    run('init'); run('apply', '-auto-approve'); deliver('one')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    values = output()
    for name, identifier in [('aws_pipes_pipe.kinesis', values['pipes']['kinesis']), ('aws_pipes_pipe.dynamodb', values['pipes']['dynamodb']),
                              ('aws_kinesis_stream.source', values['kinesis']), ('aws_dynamodb_table.source', values['dynamodb'])]:
        subprocess.run([terraform, 'state', 'rm', name], cwd=work, capture_output=True, check=True)
        run('import', name, identifier)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two']
    run('apply', '-auto-approve'); deliver('two')
    for service, process in processes.items():
        process.kill(); process.wait(timeout=10); services(service)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    deliver('two')
    run('destroy', '-auto-approve')
    assert apis['pipes'].list_pipes()['Pipes'] == []
    assert apis['sqs'].list_queues().get('QueueUrls', []) == []
    assert apis['kinesis'].list_streams()['StreamNames'] == []
    assert apis['dynamodb'].list_tables()['TableNames'] == []
    def cleaned():
        with sqlite3.connect(tmp_path/'pipes/state.sqlite') as db: return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
    until(cleaned)
    for service in ['kinesis', 'dynamodb']:
        with sqlite3.connect(tmp_path/service/'state.sqlite') as db:
            assert db.execute('SELECT snapshot FROM stream_source_pins').fetchall() == [(None,)]
