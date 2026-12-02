"""Logs delivery policy lifecycle using unchanged AWS provider resources."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_logs import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_resource_policy_lifecycle(emulator, tmp_path, monkeypatch, version):
    process, endpoint, _ = emulator(); api = client(endpoint)
    temporary = tmp_path.parent/'terraform-tmp'; temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR', str(temporary))
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/logs-resource-policy', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config = work/'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl', work/'.terraform.lock.hcl')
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
    saved = api.describe_resource_policies()['resourcePolicies'][0]
    assert saved['policyName'] == 'local-delivery'
    statement = json.loads(saved['policyDocument'])['Statement'][0]
    assert statement['Sid'] == 'one'
    assert statement['Resource'] == api.describe_log_groups()['logGroups'][0]['arn']
    resource = 'aws_cloudwatch_log_resource_policy.app'
    subprocess.run([terraform, 'state', 'rm', resource], cwd=work, capture_output=True, check=True)
    run('import', resource, 'local-delivery')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two']; run('apply', '-auto-approve')
    updated = api.describe_resource_policies()['resourcePolicies'][0]
    assert json.loads(updated['policyDocument'])['Statement'][0]['Sid'] == 'two'
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_resource_policies()['resourcePolicies'] == [updated]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    api.delete_resource_policy(policyName='local-delivery')
    run('apply', '-auto-approve')
    assert json.loads(api.describe_resource_policies()['resourcePolicies'][0]['policyDocument'])['Statement'][0]['Sid'] == 'two'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.describe_resource_policies()['resourcePolicies'] == []
    assert api.describe_log_groups()['logGroups'] == []
