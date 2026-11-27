import os
import sqlite3

import pytest
import requests

from test_instances import AMI, ec2_client, vm_tools
from test_ssm import client
from botocore.exceptions import ClientError
from test_ec2_images import registration
from test_ebs_snapshots import snapshot


def error(code, action, *args, **kwargs):
    with pytest.raises(ClientError) as caught:
        action(*args, **kwargs)
    assert caught.value.response['Error']['Code']==code, caught.value.response

SECOND = 'ami-00000000000000002'
PUBLIC = '/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64'
PUBLIC_AMI = 'ami-0a202300000000001'


def start(emulator, vm_tools):
    qemu,qemu_img,image = vm_tools
    return emulator('--qemu',qemu,'--qemu-img',qemu_img,
                    '--ec2-image',f'{AMI}={image}', '--ec2-image',f'{SECOND}={image}',
                    '--ec2-image',f'{PUBLIC_AMI}={image}',
                    executable=os.environ.get('AWS_MOCK_AMI_SSM_BINARY'))


def parameter(ssm, name='/app/image', value=AMI, **kwargs):
    return ssm.put_parameter(Name=name,Value=value,Type='String',DataType='aws:ec2:image',**kwargs)


def template(ec2, image, name='alias-template', **kwargs):
    return ec2.create_launch_template(LaunchTemplateName=name,LaunchTemplateData={'ImageId':image,'InstanceType':'t3.micro'},**kwargs)['LaunchTemplate']['LaunchTemplateId']


def versions(ec2, tid, **kwargs):
    return ec2.describe_launch_template_versions(LaunchTemplateId=tid,**kwargs)['LaunchTemplateVersions']


def test_image_parameter_validation_versions_scope_and_atomic_updates(emulator,vm_tools):
    process,endpoint,database = start(emulator,vm_tools);ssm=client(endpoint)
    assert parameter(ssm)['Version']==1
    before=ssm.get_parameter(Name='/app/image')['Parameter']
    assert before['Value']==AMI and before['DataType']=='aws:ec2:image'
    assert ssm.describe_parameters(ParameterFilters=[{'Key':'DataType','Values':['aws:ec2:image']}])['Parameters'][0]['Name']=='/app/image'
    for value in ['ami-invalid','ami-00000000000000003',AMI+','+SECOND,'resolve:ssm:'+PUBLIC]:
        error('ValidationException',parameter,ssm,value=value,Overwrite=True)
        assert ssm.get_parameter(Name='/app/image')['Parameter']==before
    for kind in ['StringList','SecureString']:
        error('ValidationException',ssm.put_parameter,Name='/bad/'+kind,Value=AMI,Type=kind,DataType='aws:ec2:image')
    error('ValidationException',ssm.put_parameter,Name='/app/image',Value='ordinary',Type='String',DataType='text',Overwrite=True)
    ssm.put_parameter(Name='/text',Value=AMI,Type='String')
    error('ValidationException',parameter,ssm,name='/text',Overwrite=True)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_image_version BEFORE INSERT ON ssm_versions WHEN NEW.name='/app/image' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',parameter,ssm,value=SECOND,Overwrite=True)
    assert ssm.get_parameter(Name='/app/image')['Parameter']==before
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_image_version')
    ssm.label_parameter_version(Name='/app/image',Labels=['stable'])
    parameter(ssm,value=SECOND,Overwrite=True)
    assert ssm.get_parameter(Name='/app/image:stable')['Parameter']['Value']==AMI
    assert ssm.get_parameter(Name='/app/image:2')['Parameter']['Value']==SECOND
    assert [p['DataType'] for p in ssm.get_parameter_history(Name='/app/image')['Parameters']]==['aws:ec2:image']*2
    process.kill();process.wait(timeout=10);start(emulator,vm_tools)
    assert ssm.get_parameter(Name='/app/image')['Parameter']['Value']==SECOND
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        error('ParameterNotFound',other.get_parameter,Name='/app/image')
        # Configured image mappings are available in every local account/region.
        assert parameter(other)['Version']==1


def test_alias_template_versions_resolution_updates_failures_and_restart(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ssm=client(endpoint);ec2=ec2_client(endpoint)
    parameter(ssm);ssm.label_parameter_version(Name='/app/image',Labels=['stable'])
    alias='resolve:ssm:/app/image';tid=template(ec2,alias,ClientToken='create-alias')
    second=ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'ImageId':alias+':1'})['LaunchTemplateVersion']
    third=ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'ImageId':alias+':stable'})['LaunchTemplateVersion']
    assert second['LaunchTemplateData']['ImageId']==alias+':1'
    assert [v['LaunchTemplateData']['ImageId'] for v in versions(ec2,tid)]==[alias,alias+':1',alias+':stable']
    assert {v['LaunchTemplateData']['ImageId'] for v in versions(ec2,tid,ResolveAlias=True)}=={AMI}
    parameter(ssm,value=SECOND,Overwrite=True)
    assert [v['LaunchTemplateData']['ImageId'] for v in versions(ec2,tid,ResolveAlias=True)]==[SECOND,AMI,AMI]
    ssm.label_parameter_version(Name='/app/image',ParameterVersion=2,Labels=['stable'])
    assert versions(ec2,tid,Versions=['3'],ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==SECOND
    arn=ssm.get_parameter(Name='/app/image')['Parameter']['ARN']
    assert versions(ec2,template(ec2,'resolve:ssm:'+arn+':1',name='arn-template'),ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==AMI
    public=template(ec2,'resolve:ssm:'+PUBLIC,name='public-template')
    assert versions(ec2,public,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==PUBLIC_AMI
    public_arn=ssm.get_parameter(Name=PUBLIC)['Parameter']['ARN']
    public_by_arn=template(ec2,'resolve:ssm:'+public_arn+':1',name='public-arn-template')
    assert versions(ec2,public_by_arn,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==PUBLIC_AMI
    ec2.create_launch_template_version(LaunchTemplateId=public,SourceVersion='1',LaunchTemplateData={})
    ssm.delete_parameter(Name='/app/image')
    # Missing aliases remain visible in a resolved listing, without hiding other versions.
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==alias
    assert template(ec2,alias,ClientToken='create-alias')==tid
    error('SsmInvalidParameter',ec2.create_launch_template_version,LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={})
    assert len(versions(ec2,tid))==3
    assert versions(ec2,public,MaxResults=1,ResolveAlias=True)[0]['VersionNumber']==1
    process.kill();process.wait(timeout=10);start(emulator,vm_tools)
    assert versions(ec2,public,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==PUBLIC_AMI
    with sqlite3.connect(database) as db:
        doc=db.execute("SELECT attributes FROM ec2_resources WHERE id=?",(public,)).fetchone()[0]
        assert 'resolve:ssm:'+PUBLIC in doc and PUBLIC_AMI not in doc


def test_invalid_aliases_are_rejected_before_resources_or_template_versions_are_created(emulator,vm_tools):
    _,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);ssm=client(endpoint)
    parameter(ssm)
    ssm.put_parameter(Name='/text',Value=AMI,Type='String')
    ssm.put_parameter(Name='/list',Value=AMI,Type='StringList')
    arn=ssm.get_parameter(Name='/app/image')['Parameter']['ARN']
    names=['/missing','/app/image:99','/text','/list',PUBLIC.replace('x86_64','arm64'),arn.replace('000000000000','111111111111'),arn.replace('us-east-1','eu-west-1'),'/aws/reference/secretsmanager/private']
    for name in names:
        alias='resolve:ssm:'+name
        error('SsmInvalidParameter',template,ec2,alias)
        error('InvalidAMIID.NotFound',ec2.run_instances,ImageId=alias,MinCount=1,MaxCount=1)
    error('InvalidAMIID.Malformed',ec2.run_instances,ImageId='resolve:ssm:',MinCount=1,MaxCount=1)
    assert ec2.describe_launch_templates()['LaunchTemplates']==[]
    assert ec2.describe_instances()['Reservations']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
    assert ec2.describe_volumes()['Volumes']==[]
    tid=template(ec2,'resolve:ssm:/app/image')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_template_write BEFORE UPDATE ON ec2_resources WHEN NEW.kind='launch-template' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',ec2.create_launch_template_version,LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'ImageId':'resolve:ssm:/app/image:1'})
    assert len(versions(ec2,tid))==1


def test_registered_ami_parameters_validate_account_region_and_deregistration(emulator,vm_tools):
    _,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint);ssm=client(endpoint)
    volume=ec2.create_volume(AvailabilityZone='us-east-1a',Size=1)['VolumeId']
    sid=snapshot(ec2,VolumeId=volume)['SnapshotId']
    ami=ec2.register_image(**registration(sid))['ImageId']
    parameter(ssm,value=ami)
    tid=template(ec2,'resolve:ssm:/app/image')
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        error('ValidationException',parameter,other,value=ami)
    ec2.deregister_image(ImageId=ami)
    assert ssm.get_parameter(Name='/app/image')['Parameter']['Value']==ami
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']=='resolve:ssm:/app/image'
    error('ValidationException',parameter,ssm,value=ami,Overwrite=True)
    error('InvalidAMIID.NotFound',ec2.run_instances,LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1)
    assert ec2.describe_instances()['Reservations']==[]
    ec2.delete_launch_template(LaunchTemplateId=tid);ec2.delete_snapshot(SnapshotId=sid);ec2.delete_volume(VolumeId=volume)


def test_alias_state_preserved_when_ssm_or_ec2_modules_are_removed(emulator,vm_tools):
    ec2_only=os.environ.get('AWS_MOCK_EC2_ONLY_BINARY');ssm_only=os.environ.get('AWS_MOCK_SSM_BINARY');s3_only=os.environ.get('AWS_MOCK_S3_BINARY')
    if not all([ec2_only,ssm_only,s3_only]):pytest.skip('Set EC2-only, SSM-only and S3-only binaries for module recovery')
    process,endpoint,database=start(emulator,vm_tools);ssm=client(endpoint);ec2=ec2_client(endpoint)
    parameter(ssm);tid=template(ec2,'resolve:ssm:/app/image')
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=ec2_only)
    assert versions(ec2,tid)[0]['LaunchTemplateData']['ImageId']=='resolve:ssm:/app/image'
    error('NotImplemented',ec2.describe_launch_template_versions,LaunchTemplateId=tid,ResolveAlias=True)
    error('NotImplemented',ec2.run_instances,LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--endpoint',endpoint,executable=ssm_only)
    assert ssm.get_parameter(Name='/app/image')['Parameter']['Value']==AMI
    error('NotImplemented',parameter,ssm,value=SECOND,Overwrite=True)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=s3_only)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services'])=={'s3'}
    process.kill();process.wait(timeout=10);process,_,_=start(emulator,vm_tools)
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==AMI
    parameter(ssm,value=SECOND,Overwrite=True)
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==SECOND
    process.kill();process.wait(timeout=10)
    qemu,qemu_img,image=vm_tools
    process,_,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_AMI_SSM_BINARY'))
    assert ssm.get_parameter(Name='/app/image')['Parameter']['Value']==SECOND
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']=='resolve:ssm:/app/image'
    error('ValidationException',parameter,ssm,value=SECOND,Overwrite=True)
    error('InvalidAMIID.NotFound',ec2.run_instances,LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1)
    process.kill();process.wait(timeout=10);start(emulator,vm_tools)
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==SECOND
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_mapped_images'").fetchall()
