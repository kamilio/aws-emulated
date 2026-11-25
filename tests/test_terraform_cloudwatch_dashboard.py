import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_cloudwatch_metrics import client


def test_terraform_dashboard_update_import_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudwatch-dashboard', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    expected = api.get_dashboard(DashboardName='local-application')
    arn = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['dashboard_arn']['value']
    assert arn == expected['DashboardArn']
    assert json.loads(expected['DashboardBody'])['widgets'][0]['properties']['markdown'] == 'Local production environment'
    subprocess.run([terraform, 'state', 'rm', 'aws_cloudwatch_dashboard.app'], cwd=work, check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_cloudwatch_dashboard.app', 'local-application'], cwd=work, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=heading=Updated local environment']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert json.loads(client(endpoint, 'eu-west-1').get_dashboard(DashboardName='local-application')['DashboardBody'])['widgets'][0]['properties']['markdown'] == 'Updated local environment'
    run('destroy', '-auto-approve', *variables)
    assert api.list_dashboards()['DashboardEntries'] == []
