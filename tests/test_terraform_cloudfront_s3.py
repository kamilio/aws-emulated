import base64
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_cloudfront_s3 import client, s3
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('topology',['independent','combined'])
def test_terraform_cloudfront_s3_origins(emulator,services,tmp_path,version,topology):
    kp,ke,_=services('kms')
    if topology=='independent':
        sp,se,_=services('s3');cp,ce,cd=services('cloudfront')
    else:
        binary=os.environ.get('AWS_MOCK_CLOUDFRONT_S3_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_CLOUDFRONT_S3_BINARY')
        cp,ce,cd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
        se=ce;services.endpoints.update({'s3':se,'cloudfront':ce});publish(tmp_path,services.endpoints)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudfront-s3',work)
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoints='+json.dumps({'s3':se,'cloudfront':ce,'kms':ke})]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,(result.stdout+result.stderr)[-18000:]
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    initial=outputs();api=client(ce);objects=s3(se)
    def traffic(body):
        base=ce+'/_cloudfront/'+initial['distribution_id']
        for path in ['/','/legacy/index.html']:
            response=requests.get(base+path,timeout=15)
            assert response.status_code==200,response.text
            assert response.content==body
            assert response.headers['x-amz-server-side-encryption']==('aws:kms' if path=='/' else 'AES256')
        response=requests.get(base+'/',headers={'Range':'bytes=-2'},timeout=15)
        assert response.status_code==206 and response.content==body[-2:]
    traffic(b'local\x00bytes')
    assert 'No changes' in run('plan','-detailed-exitcode')
    imports=[('aws_cloudfront_distribution.assets',initial['distribution_id']),('aws_cloudfront_origin_access_control.assets',initial['control_id']),('aws_cloudfront_origin_access_identity.legacy',initial['identity_id']),('aws_s3_bucket.assets',initial['bucket']),('aws_s3_bucket_policy.assets',initial['bucket']),('aws_s3_bucket_public_access_block.assets',initial['bucket']),('aws_s3_bucket_server_side_encryption_configuration.assets',initial['bucket']),('aws_kms_key.objects',initial['key'])]
    for address,identifier in imports:
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,identifier)
    run('plan','-out=import.plan')
    imported=json.loads(subprocess.check_output([terraform,'show','-json','import.plan'],cwd=work))
    changes={r['address']:r['change'] for r in imported['resource_changes'] if r['change']['actions']!=['no-op']}
    assert set(changes)=={'aws_s3_bucket.assets','aws_kms_key.objects'}
    expected={'aws_s3_bucket.assets':{'force_destroy'},'aws_kms_key.objects':{'bypass_policy_lockout_safety_check','deletion_window_in_days'}}
    for address,change in changes.items():
        assert change['actions']==['update']
        assert {key for key in change['after'] if change['before'].get(key)!=change['after'][key]}==expected[address]
    run('apply','-auto-approve');assert outputs()==initial
    assert 'No changes' in run('plan','-detailed-exitcode')
    payload=b'changed\x00\xff';variables += ['-var=revision=two','-var=payload='+base64.b64encode(payload).decode()]
    run('apply','-auto-approve');assert outputs()==initial;traffic(payload)
    assert api.get_origin_access_control(Id=initial['control_id'])['OriginAccessControl']['OriginAccessControlConfig']['Description']=='two'
    if topology=='independent':
        for process,name in [(sp,'s3'),(cp,'cloudfront'),(kp,'kms')]:
            process.kill();process.wait(timeout=15);services(name)
    else:
        cp.kill();cp.wait(timeout=15);emulator(executable=binary)
        kp.kill();kp.wait(timeout=15);services('kms')
    traffic(payload);assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not objects.list_buckets()['Buckets']
    assert api.list_distributions()['DistributionList']['Quantity']==0
    assert api.list_origin_access_controls()['OriginAccessControlList']['Quantity']==0
    assert api.list_cloud_front_origin_access_identities()['CloudFrontOriginAccessIdentityList']['Quantity']==0
