import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client
from test_cloudfront_failover import backend, request
from test_cloudfront_standard_logs import files, pending
from test_discovered_logs import services, until
from test_sns import client as aws


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_independent_standard_logs_terraform_lifecycle(services, tmp_path, version):
    owner,s3_endpoint,_=services('s3');source,endpoint,database=services('cloudfront')
    api=client(endpoint);s3=aws(s3_endpoint,'s3')
    with backend('application') as (port,_,_,_):
        work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudfront-standard-logs',work)
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
        variables={'endpoint':endpoint,'s3_endpoint':s3_endpoint,'origin_port':port}
        values=work/'terraform.tfvars.json';values.write_text(json.dumps(variables))
        terraform=str(Path('.tools/terraform').resolve())
        def run(*args):
            result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=240)
            assert result.returncode==0,(result.stdout+result.stderr)[-18000:]
            return result.stdout
        def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
        run('init','-lockfile=readonly');run('apply','-auto-approve');out=outputs();dist,bucket=out['distribution'],out['bucket']
        def traffic(path,prefix,cookie):
            status,headers,_=request(endpoint,dist,path,headers={'Cookie':'included-on-request'})
            assert status==200
            found=until(lambda:[(key,row) for key,row in files(s3,bucket) if row['x-edge-request-id']==headers['x-amz-cf-id']])
            assert found[0][0].startswith(prefix) and found[0][1]['cs(Cookie)']==cookie
            until(lambda:pending(database)==0)
        traffic('/created','access/','-');assert 'No changes' in run('plan','-detailed-exitcode')
        for resource,identifier in [('aws_cloudfront_distribution.application',dist),('aws_s3_bucket.logs',bucket),('aws_s3_bucket_ownership_controls.logs',bucket)]:
            subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL);run('import',resource,identifier)
        # force_destroy is a local Terraform preference, absent from S3's API.
        run('plan','-out=import.plan')
        plan=json.loads(subprocess.check_output([terraform,'show','-json','import.plan'],cwd=work))
        changes=[r for r in plan.get('resource_changes',[]) if r['change']['actions']!=['no-op']]
        assert len(changes)==1 and changes[0]['address']=='aws_s3_bucket.logs' and changes[0]['change']['actions']==['update']
        before,after=changes[0]['change']['before'],changes[0]['change']['after']
        assert {k for k in before.keys()|after.keys() if before.get(k)!=after.get(k)}=={'force_destroy'}
        run('apply','-auto-approve','import.plan');assert 'No changes' in run('plan','-detailed-exitcode')
        variables.update(prefix='changed/',cookies=True,revision='two');values.write_text(json.dumps(variables));run('apply','-auto-approve')
        traffic('/updated','changed/','included-on-request')
        owner.kill();owner.wait(timeout=10);request(endpoint,dist,'/queued')
        assert pending(database)==1
        source.kill();source.wait(timeout=10);services('s3');services('cloudfront')
        until(lambda:any(row['cs-uri-stem']=='/queued' for _,row in files(s3,bucket)))
        traffic('/restarted','changed/','included-on-request');assert 'No changes' in run('plan','-detailed-exitcode')
        variables['logging']=False;values.write_text(json.dumps(variables));run('apply','-auto-approve')
        request(endpoint,dist,'/disabled');assert pending(database)==0 and len(files(s3,bucket))==4
        assert not api.get_distribution(Id=dist)['Distribution']['DistributionConfig']['Logging']['Enabled']
        assert 'No changes' in run('plan','-detailed-exitcode');run('destroy','-auto-approve')
        assert api.list_distributions()['DistributionList']['Quantity']==0 and not s3.list_buckets()['Buckets']
