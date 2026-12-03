import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_acm import certificate, material
from test_cloudfront import client, origin
from test_discovered_logs import services
from test_sns import client as aws


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('independent',[False,True])
def test_terraform_cloudfront_certificate_lifecycle(emulator,services,tmp_path,origin,version,independent):
    if independent:
        running={name:services(name) for name in ['cloudfront','acm','iam']}
        endpoints={name:values[1] for name,values in running.items()}
    else:
        binary=os.environ.get('AWS_MOCK_CLOUDFRONT_FULL_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_CLOUDFRONT_FULL_BINARY to cli,cloudfront,acm,iam')
        process,endpoint,_=emulator(executable=binary)
        endpoints={name:endpoint for name in ['cloudfront','acm','iam']}
    api=client(endpoints['cloudfront']);acm=aws(endpoints['acm'],'acm');iam=aws(endpoints['iam'],'iam')
    port,_=origin;work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudfront-certificates',work)
    source=work/'main.tf';source.write_text(source.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    root=certificate('CloudFront root',ca=True);value=material(certificate(issuer=root),[root])
    for name,key in [('cert.pem','Certificate'),('key.pem','PrivateKey'),('chain.pem','CertificateChain')]:
        (work/name).write_bytes(value[key])
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=origin_port='+str(port),'-var=service_endpoints='+json.dumps(endpoints)]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,(result.stdout+result.stderr)[-16000:]
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    initial=outputs();identifier=initial['distribution_id']
    assert acm.describe_certificate(CertificateArn=initial['acm_arn'])['Certificate']['InUseBy']==[initial['distribution_arn']]
    def traffic():
        result=requests.get(endpoints['cloudfront']+'/_cloudfront/'+identifier+'/object?from=terraform',timeout=10)
        assert result.content==b'origin\x00\xff/object?from=terraform'
    traffic();assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_cloudfront_distribution.app'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_cloudfront_distribution.app',identifier)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=certificate=iam','-var=revision=two'];run('apply','-auto-approve')
    assert outputs()==initial
    assert acm.describe_certificate(CertificateArn=initial['acm_arn'])['Certificate']['InUseBy']==[]
    with pytest.raises(iam.exceptions.DeleteConflictException):iam.delete_server_certificate(ServerCertificateName='cloudfront-app')
    if independent:
        for name,(process,_,_) in running.items():process.kill();process.wait(timeout=10);services(name)
    else:process.kill();process.wait(timeout=10);emulator(executable=binary)
    traffic();assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=certificate=default'];run('apply','-auto-approve')
    assert api.get_distribution(Id=identifier)['Distribution']['DistributionConfig']['ViewerCertificate']['CloudFrontDefaultCertificate']
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_distributions()['DistributionList']['Quantity']==0
    assert acm.list_certificates()['CertificateSummaryList']==[]
    assert iam.list_server_certificates()['ServerCertificateMetadataList']==[]
