"""Saved Logs queries through two AWS provider versions and standalone Logs."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_logs import client
from test_logs_insights import put, start, wait, rows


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
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    identifier = outputs['query_id']['value']
    summary_id = outputs['summary_id']['value']
    def definition(identifier):
        return next(v for v in api.describe_query_definitions()['queryDefinitions'] if v['queryDefinitionId']==identifier)
    def check_summary(revision, message):
        summary = definition(summary_id)
        assert summary['name']=='ApplicationSummary/'+revision
        response=wait(api,start(api,'/local/query-definition',summary['queryString']))
        assert rows(response)==[{'total':'1','last':message,'revision':revision}]
        assert response['statistics']['recordsMatched']==1
        return summary
    saved = definition(identifier)
    assert saved['queryDefinitionId'] == identifier and saved['name'] == 'Application/one'
    assert saved['logGroupNames'] == ['/local/query-definition']
    api.create_log_stream(logGroupName='/local/query-definition',logStreamName='app')
    put(api,'/local/query-definition',[{'revision':'one','message':'first'},{'revision':'other'}])
    first_query=start(api,'/local/query-definition',saved['queryString'])
    assert [json.loads(v['@message'])['message'] for v in rows(wait(api,first_query))]==['first']
    check_summary('one','first')
    for resource, resource_id in [('aws_cloudwatch_query_definition.app',identifier),('aws_cloudwatch_query_definition.summary',summary_id)]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, capture_output=True, check=True)
        import_id = 'arn:aws:logs:us-east-1:000000000000:query-definition:'+resource_id if version == '5.100.0' else resource_id
        run('import', resource, import_id)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two']; run('apply', '-auto-approve')
    updated = definition(identifier)
    assert updated['queryDefinitionId'] == identifier and updated['name'] == 'Application/two'
    assert "revision = 'two'" in updated['queryString']
    put(api,'/local/query-definition',[{'revision':'two','message':'updated'}])
    updated_query=start(api,'/local/query-definition',updated['queryString'])
    assert [json.loads(v['@message'])['message'] for v in rows(wait(api,updated_query))]==['updated']
    summary=check_summary('two','updated')
    process.kill(); process.wait(timeout=10); emulator()
    assert sorted(api.describe_query_definitions()['queryDefinitions'],key=lambda v:v['name']) == [updated,summary]
    assert check_summary('two','updated')==summary
    assert [json.loads(v['@message'])['message'] for v in rows(wait(api,updated_query))]==['updated']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.describe_query_definitions()['queryDefinitions'] == []
    assert api.describe_log_groups()['logGroups'] == []
