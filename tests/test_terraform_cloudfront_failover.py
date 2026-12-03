import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client
from test_cloudfront_failover import backend, request
from test_cloudfront_s3 import s3
from test_discovered_logs import services


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_independent_origin_failover_terraform_lifecycle(services, tmp_path, version):
    owner, s3_endpoint, _ = services('s3'); front, endpoint, _ = services('cloudfront')
    api = client(endpoint); objects = s3(s3_endpoint)
    with backend('application') as (port, routes, seen, _):
        routes['*'] = {'status':503}
        work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/cloudfront-failover', work)
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + version))
        shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
        variables = {'endpoint': endpoint, 's3_endpoint': s3_endpoint, 'origin_port': port}
        values = work / 'terraform.tfvars.json'; values.write_text(json.dumps(variables))
        terraform = str(Path('.tools/terraform').resolve())
        def run(*args):
            result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=240)
            assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
            return result.stdout
        run('init','-lockfile=readonly'); run('apply','-auto-approve')
        outputs = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
        dist = outputs['distribution']
        assert request(endpoint,dist,'/application')[::2] == (200,b'fallback one')
        assert 'No changes' in run('plan','-detailed-exitcode')
        for resource, identifier in [('aws_cloudfront_distribution.application',dist),('aws_cloudfront_origin_access_control.pages',outputs['oac']),('aws_s3_bucket.pages',outputs['bucket']),('aws_s3_object.page',outputs['bucket']+'/errors/index.html'),('aws_s3_bucket_policy.pages',outputs['bucket'])]:
            subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
            run('import',resource,identifier)
        # Object content is configured locally and cannot be recovered through import.
        run('apply','-auto-approve'); assert 'No changes' in run('plan','-detailed-exitcode')
        variables.update(revision='two',response_code=503); values.write_text(json.dumps(variables)); run('apply','-auto-approve')
        assert request(endpoint,dist,'/application')[::2] == (503,b'fallback two')
        routes['*'] = {'status':200}; assert request(endpoint,dist,'/application')[2] == b'application/application'
        routes['*'] = {'status':503}
        front.kill(); front.wait(timeout=10); owner.kill(); owner.wait(timeout=10)
        services('s3'); services('cloudfront')
        assert request(endpoint,dist,'/application')[::2] == (503,b'fallback two')
        assert 'No changes' in run('plan','-detailed-exitcode')
        current = api.get_distribution_config(Id=dist); cfg = current['DistributionConfig']
        cfg['OriginGroups']['Items'][0]['FailoverCriteria']['StatusCodes'] = {'Quantity':1,'Items':[404]}
        cfg['CustomErrorResponses']['Items'][0]['ResponseCode'] = '200'
        api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=cfg)
        assert request(endpoint,dist,'/application')[2] == b'application/application'
        run('apply','-auto-approve'); assert request(endpoint,dist,'/application')[::2] == (503,b'fallback two')
        assert 'No changes' in run('plan','-detailed-exitcode')
        run('destroy','-auto-approve')
        assert api.list_distributions()['DistributionList']['Quantity'] == 0
        assert not objects.list_buckets()['Buckets']
