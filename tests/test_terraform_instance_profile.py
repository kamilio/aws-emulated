import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI, vm_tools, ec2_client, wait_application
from test_sns import client
from test_discovered_logs import services, until
from test_discovered_credentials import api
from test_scheduler import records


@pytest.mark.parametrize('independent,version',[(False,'6.70.0'),(True,'6.74.0'),(True,'5.100.0')],ids=['combined','independent-6','independent-5'])
def test_terraform_instance_profile_updates_metadata_restart_and_destroy(emulator,vm_tools,tmp_path,services,independent,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    arguments=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    binary=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_BINARY') if independent else None
    if independent and not binary:pytest.skip('Set AWS_MOCK_EC2_CREDENTIALS_BINARY')
    owners={}
    if independent:
        for service in ['iam','sts']:owners[service]=services(service)
        arguments+=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*arguments,executable=binary)
    iam_endpoint=owners['iam'][1] if independent else endpoint
    sts_endpoint=owners['sts'][1] if independent else endpoint
    ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/instance-profile',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    if independent:shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps({name:owner[1] for name,owner in owners.items()} | {'ec2':endpoint})]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();iid=first['instance_id']
    assert wait_application(first['public_ip'],ec2,iid).startswith('Terraform launched')
    session=requests.Session();session.trust_env=False
    assert session.get('http://'+first['public_ip']+':8080/identity.json',timeout=5).json()['instanceId']==iid
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['IamInstanceProfile']['Arn']==first['profile']
    def identity(expected):
        seed=json.loads(records(database,"SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",[iid])[0][0])['seedToken']
        base=f'{endpoint}/__aws_mock/ec2/{iid}/{seed}/imds/latest/'
        token=requests.put(base+'api/token',headers={'x-aws-ec2-metadata-token-ttl-seconds':'60'},timeout=5)
        value=requests.get(base+'meta-data/iam/security-credentials/terraform-ec2-'+expected,headers={'x-aws-ec2-metadata-token':token.text},timeout=10).json()
        assert value['Code']=='Success',value
        credentials={'AccessKeyId':value['AccessKeyId'],'SecretAccessKey':value['SecretAccessKey'],'SessionToken':value['Token']}
        assert api('sts',sts_endpoint,credentials).get_caller_identity()['Arn'].endswith('/terraform-ec2-'+expected+'/'+iid)
        return value['AccessKeyId']
    identity('first')
    for resource,identifier in [('aws_iam_role.roles["first"]','terraform-ec2-first'),('aws_iam_instance_profile.roles["first"]','terraform-ec2-first')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=profile=second','-var=tokens=optional']
    run('apply','-auto-approve',*variables);second=output()
    assert second['instance_id']==iid and second['profile']!=first['profile']
    described=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert described['MetadataOptions']['HttpTokens']=='optional'
    assert described['IamInstanceProfile']['Arn']==second['profile']
    credential_key=identity('second')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert wait_application(first['public_ip'],ec2,iid).startswith('Terraform launched')
    if independent:
        for service,(owner,_,_) in owners.items():
            owner.kill();owner.wait(timeout=10);services(service)
        assert identity('second')==credential_key
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert ec2.describe_iam_instance_profile_associations()['IamInstanceProfileAssociations']==[]
    assert client(iam_endpoint,'iam').list_instance_profiles()['InstanceProfiles']==[]
    if independent:
        until(lambda:records(database,'SELECT count(*) FROM ec2_profile_credentials')==[(0,)])
        assert records(owners['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]
