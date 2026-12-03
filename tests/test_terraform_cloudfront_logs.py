import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client
from test_cloudfront_failover import backend, request
from test_cloudfront_logs import records
from test_discovered_logs import services, until, pending
from test_sns import client as aws


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_independent_default_logs_terraform_lifecycle(services, tmp_path, version):
    owner, log_endpoint, _ = services('logs'); source, endpoint, database = services('cloudfront')
    api = client(endpoint); logs = aws(log_endpoint, 'logs')
    with backend('application') as (port, _, _, _):
        work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/cloudfront-logs', work)
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + version))
        shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
        variables = {'endpoint': endpoint, 'logs_endpoint': log_endpoint, 'origin_port': port}
        values = work / 'terraform.tfvars.json'; values.write_text(json.dumps(variables))
        terraform = str(Path('.tools/terraform').resolve())
        def run(*args):
            result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=240)
            assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
            return result.stdout
        run('init','-lockfile=readonly'); run('apply','-auto-approve')
        outputs = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
        dist, group = outputs['distribution'], outputs['group']
        def traffic(path):
            status, headers, body = request(endpoint,dist,path)
            assert status == 200 and body == ('application' + path).encode()
            found = until(lambda: [r for r in records(logs,dist) if r['requestId'] == headers['x-amz-cf-id']])
            assert found[0]['path'] == path
            until(lambda: pending(database) == 0)
        traffic('/created'); assert 'No changes' in run('plan','-detailed-exitcode')
        for resource, identifier in [('aws_cloudfront_distribution.application',dist),('aws_cloudwatch_log_group.access',group)]:
            subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
            run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
        variables.update(revision='two',retention=14); values.write_text(json.dumps(variables)); run('apply','-auto-approve')
        traffic('/updated')
        assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 14
        owner.kill(); owner.wait(timeout=10)
        assert request(endpoint,dist,'/queued')[0] == 200
        assert pending(database) == 1
        source.kill(); source.wait(timeout=10); services('logs'); services('cloudfront')
        until(lambda: any(r['path'] == '/queued' for r in records(logs,dist)))
        traffic('/restarted'); assert 'No changes' in run('plan','-detailed-exitcode')
        logs.put_retention_policy(logGroupName=group,retentionInDays=1)
        run('apply','-auto-approve')
        assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 14
        assert 'No changes' in run('plan','-detailed-exitcode')
        assert len(records(logs,dist)) == 4
        run('destroy','-auto-approve')
        assert api.list_distributions()['DistributionList']['Quantity'] == 0
        assert not logs.describe_log_groups()['logGroups']
