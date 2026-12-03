import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_appconfig import client, retrieve, error
from test_appconfigdata import data_client, start, poll
from test_discovered_logs import services


@pytest.mark.parametrize('provider', ['5.100.0', '6.74.0'])
def test_terraform_appconfig_lifecycle(services, tmp_path, provider):
    sts_process, sts_endpoint, _ = services('sts')
    process, endpoint, _ = services('appconfig')
    api = client(endpoint)
    data_process, data_endpoint, _ = services('appconfigdata')
    data = data_client(data_endpoint)
    token = None
    last_revision = None
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/appconfig', work)
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('6.74.0', provider))
    def run(command, *args):
        result = subprocess.run([terraform, command, '-input=false', '-no-color', *args],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def assert_config(revision):
        nonlocal token, last_revision
        values = output()
        current = retrieve(api, values['application'], values['environment'], values['profile'])
        assert json.loads(current['Content'].read()) == {'revision': revision, 'enabled': True}
        assert current['ContentType'] == 'application/json'
        assert current['ConfigurationVersion'] == str(values['version'])
        if token is None:
            token = start(data, [values['application'], values['environment'], values['profile'], values['strategy']])
        response, content = poll(data, token)
        if revision != last_revision:
            assert json.loads(content) == {'revision': revision, 'enabled': True}
        else:
            assert content == b''
        token = response['NextPollConfigurationToken']
        last_revision = revision
        return values
    variables = ['-var=endpoint=' + endpoint, '-var=sts_endpoint=' + sts_endpoint]
    run('init')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    values = assert_config('one')
    imports = {
        'aws_appconfig_application.app': values['application'],
        'aws_appconfig_environment.local': f"{values['environment']}:{values['application']}",
        'aws_appconfig_configuration_profile.settings': f"{values['profile']}:{values['application']}",
        'aws_appconfig_hosted_configuration_version.settings': f"{values['application']}/{values['profile']}/{values['version']}",
        'aws_appconfig_deployment_strategy.local': values['strategy'],
        'aws_appconfig_deployment.settings': f"{values['application']}/{values['environment']}/{values['deployment']}",
    }
    for resource, identifier in imports.items():
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', *variables, resource, identifier)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=revision=two', '-var=growth_factor=50']
    if provider == '5.100.0':
        # This provider panics before sending UpdateDeploymentStrategy. Preserve
        # the failure, then finish other updates without changing growth factor.
        failed = subprocess.run([terraform, 'apply', '-input=false', '-no-color', '-auto-approve', *variables],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert failed.returncode != 0
        assert 'interface conversion: interface {} is float64, not float32' in failed.stdout + failed.stderr
        assert 'appconfig.resourceDeploymentStrategyUpdate' in failed.stdout + failed.stderr
        variables[-1] = '-var=growth_factor=100'
    run('apply', '-auto-approve', *variables)
    updated = assert_config('two')
    assert updated['application'] == values['application'] and updated['version'] > values['version']
    process.kill(); process.wait(timeout=10)
    services('appconfig')
    sts_process.kill(); sts_process.wait(timeout=10)
    services('sts')
    data_process.kill(); data_process.wait(timeout=10)
    services('appconfigdata')
    assert_config('two')
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    error('ResourceNotFoundException', data.get_latest_configuration, ConfigurationToken=token)
    assert api.list_applications()['Items'] == []
    assert all(v['Id'].startswith('AppConfig.') for v in api.list_deployment_strategies()['Items'])
