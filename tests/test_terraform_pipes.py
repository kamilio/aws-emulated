import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services
from test_pipes import client, receive


@pytest.mark.parametrize('provider', ['5.100.0', '6.74.0'])
def test_independent_pipes_lifecycle(services, tmp_path, provider):
    processes = {}
    for service in ['pipes', 'sqs', 'sts']: processes[service] = services(service)[0]
    sqs = client(services.endpoints['sqs'], 'sqs')
    api = client(services.endpoints['pipes'])
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/pipes', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('6.74.0', provider))
    variables = ['-var=endpoints=' + json.dumps(services.endpoints)]
    def run(command, *args):
        result = subprocess.run([terraform, command, '-input=false', '-no-color', *([] if command=='init' else variables), *args],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def deliver(revision):
        values = output()
        sqs.send_message(QueueUrl=values['source'], MessageBody=json.dumps({'kind': 'keep', 'value': 'real delivery'}))
        assert json.loads(receive(sqs, values['target'])[0]['Body']) == {'revision': revision, 'value': 'real delivery'}
    run('init'); run('apply', '-auto-approve'); deliver('one')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    values = output()
    subprocess.run([terraform, 'state', 'rm', 'aws_pipes_pipe.events'], cwd=work, capture_output=True, check=True)
    run('import', 'aws_pipes_pipe.events', values['pipe'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two']
    run('apply', '-auto-approve'); deliver('two')
    for service, process in processes.items():
        process.kill(); process.wait(timeout=10); services(service)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    deliver('two')
    run('destroy', '-auto-approve')
    assert api.list_pipes()['Pipes'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
