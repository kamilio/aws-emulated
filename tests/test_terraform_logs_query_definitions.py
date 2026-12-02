"""Saved Logs queries through two AWS provider versions and standalone Logs."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_logs import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_query_definition_lifecycle(emulator, tmp_path, monkeypatch, version):
    process, endpoint, _ = emulator(); api = client(endpoint)
    temporary = tmp_path.parent/'terraform-tmp'; temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR', str(temporary))
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/logs-query-definitions', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config = work/'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= '+version))
    if version == '5.100.0':
        shutil.copyfile('tests/terraform/provider-compatibility/5.100.0.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
                                 *(variables if args[0] != 'init' else []), *args[1:]],
                                cwd=work, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    identifier = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['query_id']['value']
    saved = api.describe_query_definitions()['queryDefinitions'][0]
    assert saved['queryDefinitionId'] == identifier and saved['name'] == 'Application/one'
    assert saved['logGroupNames'] == ['/local/query-definition']
    resource = 'aws_cloudwatch_query_definition.app'
    subprocess.run([terraform, 'state', 'rm', resource], cwd=work, capture_output=True, check=True)
    import_id = 'arn:aws:logs:us-east-1:000000000000:query-definition:'+identifier if version == '5.100.0' else identifier
    run('import', resource, import_id)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two']; run('apply', '-auto-approve')
    updated = api.describe_query_definitions()['queryDefinitions'][0]
    assert updated['queryDefinitionId'] == identifier and updated['name'] == 'Application/two'
    assert "revision = 'two'" in updated['queryString']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_query_definitions()['queryDefinitions'] == [updated]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.describe_query_definitions()['queryDefinitions'] == []
    assert api.describe_log_groups()['logGroups'] == []
