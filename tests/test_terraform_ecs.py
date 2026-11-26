import json
import shutil
import subprocess
from pathlib import Path

from test_ecs import client, start


def test_terraform_ecs_clusters_definitions_updates_import_restart_and_destroy(emulator, tmp_path):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ecs', work)
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    variables = ['-var=endpoint=' + endpoint]
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    before = outputs()
    variables += ['-var=environment=staging', '-var=insights=enhanced']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    after = outputs()
    assert before['cluster_arn'] == after['cluster_arn']
    assert after['definition_arn'].endswith(':2')
    assert api.describe_task_definition(taskDefinition=before['definition_arn'])['taskDefinition']['status'] == 'INACTIVE'
    assert {tag['key']: tag['value'] for tag in api.describe_task_definition(taskDefinition=after['definition_arn'], include=['TAGS'])['tags']} == {'Environment': 'staging', 'ManagedBy': 'Terraform'}
    process.kill(); process.wait(timeout=15); process, _, _ = start(emulator)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for resource, arn in [('aws_ecs_cluster.app', after['cluster_arn'].rsplit('/', 1)[1]), ('aws_ecs_task_definition.app', after['definition_arn'])]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', *variables, resource, arn)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['clusterArns'] == []
    assert api.list_task_definitions()['taskDefinitionArns'] == []
