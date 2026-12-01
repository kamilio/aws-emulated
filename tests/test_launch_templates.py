import base64
import json

import boto3
import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client


def error(code, method, **kwargs):
    with pytest.raises(ClientError) as caught:method(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value


def test_launch_template_versions_inheritance_deletion_and_retry(emulator):
    process, endpoint, _ = emulator()
    ec2=ec2_client(endpoint)
    data={'ImageId':'ami-00000000000000001','InstanceType':'t3.micro','UserData':base64.b64encode(b'#!/bin/sh\necho template').decode(),'IamInstanceProfile':{'Name':'app-role'},'MetadataOptions':{'HttpTokens':'required','HttpPutResponseHopLimit':2},'BlockDeviceMappings':[{'DeviceName':'/dev/vda','Ebs':{'VolumeSize':8,'VolumeType':'gp3','DeleteOnTermination':True}}],'NetworkInterfaces':[{'DeviceIndex':0,'SubnetId':'subnet-01234567890123456','Groups':['sg-01234567890123456'],'PrivateIpAddresses':[{'PrivateIpAddress':'10.91.0.8','Primary':True},{'PrivateIpAddress':'10.91.0.9','Primary':False}]}],'TagSpecifications':[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'from-template'}]}]}
    arguments={'LaunchTemplateName':'test-template','ClientToken':'create-test-template','VersionDescription':'initial','LaunchTemplateData':data,'TagSpecifications':[{'ResourceType':'launch-template','Tags':[{'Key':'Environment','Value':'local'}]}]}
    first=ec2.create_launch_template(**arguments)['LaunchTemplate'];tid=first['LaunchTemplateId']
    assert first['DefaultVersionNumber']==first['LatestVersionNumber']==1
    assert ec2.create_launch_template(**arguments)['LaunchTemplate']==first
    error('IdempotentParameterMismatch',ec2.create_launch_template,**{**arguments,'VersionDescription':'different'})
    error('InvalidLaunchTemplateName.AlreadyExistsException',ec2.create_launch_template,**{**arguments,'ClientToken':'different-token'})
    def versions(**kwargs):return ec2.describe_launch_template_versions(LaunchTemplateId=tid,**kwargs)['LaunchTemplateVersions']
    assert versions()[0]['LaunchTemplateData']==data
    second=ec2.create_launch_template_version(LaunchTemplateId=tid,ClientToken='new-version',SourceVersion='1',VersionDescription='second',LaunchTemplateData={'MetadataOptions':{'HttpTokens':'optional'}})['LaunchTemplateVersion']
    assert second['VersionNumber']==2 and not second['DefaultVersion']
    assert second['LaunchTemplateData']=={**data,'MetadataOptions':{'HttpTokens':'optional'}}
    assert ec2.create_launch_template_version(LaunchTemplateId=tid,ClientToken='new-version',SourceVersion='1',VersionDescription='second',LaunchTemplateData={'MetadataOptions':{'HttpTokens':'optional'}})['LaunchTemplateVersion']==second
    third=ec2.create_launch_template_version(LaunchTemplateName='test-template',LaunchTemplateData={'InstanceType':'t3.small'})['LaunchTemplateVersion']
    assert third['LaunchTemplateData']=={'InstanceType':'t3.small'}
    assert versions(Versions=['1'])[0]['LaunchTemplateData']==data
    ec2.modify_launch_template(LaunchTemplateId=tid,DefaultVersion='2')
    assert versions(Versions=['$Default'])[0]['VersionNumber']==2
    assert versions(Versions=['$Latest'])[0]['VersionNumber']==3
    assert [v['VersionNumber'] for v in versions(MinVersion='2',MaxVersion='3')]==[2,3]
    page=ec2.describe_launch_template_versions(LaunchTemplateId=tid,MaxResults=1)
    assert [v['VersionNumber'] for v in page['LaunchTemplateVersions']]==[1]
    assert versions(NextToken=page['NextToken'],MaxResults=1)[0]['VersionNumber']==2
    deleted=ec2.delete_launch_template_versions(LaunchTemplateId=tid,Versions=['1','2','3','99'])
    assert {v['VersionNumber'] for v in deleted['SuccessfullyDeletedLaunchTemplateVersions']}=={1,3}
    assert {v['VersionNumber'] for v in deleted['UnsuccessfullyDeletedLaunchTemplateVersions']}=={2,99}
    assert versions()[0]['DefaultVersion']
    error('InvalidLaunchTemplateVersion.NotFound',ec2.describe_launch_template_versions,LaunchTemplateId=tid,Versions=['1'])
    fourth=ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='$Default',LaunchTemplateData={})['LaunchTemplateVersion']
    assert fourth['VersionNumber']==4 and fourth['LaunchTemplateData']==second['LaunchTemplateData']
    process.kill();process.wait(timeout=10);emulator()
    assert [v['VersionNumber'] for v in versions()]==[2,4]
    ec2.delete_launch_template(LaunchTemplateName='test-template')
    error('InvalidLaunchTemplateId.NotFound',ec2.describe_launch_templates,LaunchTemplateIds=[tid])


def test_launch_template_filters_tags_scope_and_atomic_validation(emulator):
    _,endpoint,_=emulator();ec2=ec2_client(endpoint)
    ids=[]
    for index in range(3):
        ids.append(ec2.create_launch_template(LaunchTemplateName=f'template-{index}',LaunchTemplateData={'ImageId':'ami-00000000000000001'},TagSpecifications=[{'ResourceType':'launch-template','Tags':[{'Key':'Group','Value':'selected' if index<2 else 'other'}]}])['LaunchTemplate']['LaunchTemplateId'])
    response=ec2.describe_launch_templates(Filters=[{'Name':'tag:Group','Values':['selected']}],MaxResults=1)
    next_page=ec2.describe_launch_templates(Filters=[{'Name':'tag:Group','Values':['selected']}],MaxResults=1,NextToken=response['NextToken'])
    assert {v['LaunchTemplateId'] for v in response['LaunchTemplates']+next_page['LaunchTemplates']}==set(ids[:2])
    ec2.create_tags(Resources=[ids[0]],Tags=[{'Key':'Group','Value':'updated'}])
    assert ec2.describe_launch_templates(LaunchTemplateNames=['template-0'])['LaunchTemplates'][0]['Tags']==[{'Key':'Group','Value':'updated'}]
    assert len(ec2.describe_launch_templates(Filters=[{'Name':'launch-template-name','Values':['template-*']}])['LaunchTemplates'])==3
    for region,key in [('us-east-1','111122223333'),('eu-west-1','test')]:
        foreign=boto3.client('ec2',endpoint_url=endpoint,region_name=region,aws_access_key_id=key,aws_secret_access_key='test')
        assert foreign.describe_launch_templates()['LaunchTemplates']==[]
        error('InvalidLaunchTemplateId.NotFound',foreign.delete_launch_template,LaunchTemplateId=ids[0])
    error('InvalidParameterCombination',ec2.modify_launch_template,LaunchTemplateId=ids[0],LaunchTemplateName='template-0',DefaultVersion='1')
    error('InvalidLaunchTemplateVersion.NotFound',ec2.modify_launch_template,LaunchTemplateId=ids[0],DefaultVersion='99')
    error('InvalidParameterValue',ec2.create_launch_template_version,LaunchTemplateId=ids[0],LaunchTemplateData={'MetadataOptions':{'HttpPutResponseHopLimit':65}})
    snapshot_data={'BlockDeviceMappings':[{'DeviceName':'/dev/vda','Ebs':{'SnapshotId':'snap-01234567890123456'}},{'DeviceName':'/dev/sdf','NoDevice':''}]}
    version=ec2.create_launch_template_version(LaunchTemplateId=ids[0],LaunchTemplateData=snapshot_data)['LaunchTemplateVersion']
    assert version['LaunchTemplateData']==snapshot_data
    assert ec2.describe_launch_templates(LaunchTemplateIds=[ids[0]])['LaunchTemplates'][0]['LatestVersionNumber']==2
    error('InvalidLaunchTemplateName.NotFoundException',ec2.describe_launch_templates,LaunchTemplateNames=['missing'])
    for tid in ids:ec2.delete_launch_template(LaunchTemplateId=tid)


def test_missing_template_version_deletions_return_per_version_errors_without_leaking_scope(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    template = ec2.create_launch_template(LaunchTemplateName='scoped-deletion', LaunchTemplateData={'InstanceType': 't3.micro'})['LaunchTemplate']
    tid = template['LaunchTemplateId']
    ec2.create_launch_template_version(LaunchTemplateId=tid, LaunchTemplateData={})
    before = ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions']
    for region, account in [('us-east-1', '111122223333'), ('eu-west-1', 'test')]:
        foreign = boto3.client('ec2', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test')
        for key, value, code, omitted in [
            ('LaunchTemplateId', tid, 'launchTemplateIdDoesNotExist', 'LaunchTemplateName'),
            ('LaunchTemplateName', 'scoped-deletion', 'launchTemplateNameDoesNotExist', 'LaunchTemplateId'),
        ]:
            result = foreign.delete_launch_template_versions(**{key: value}, Versions=['1', '2', '99'])
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert not result.get('SuccessfullyDeletedLaunchTemplateVersions')
            failures = result['UnsuccessfullyDeletedLaunchTemplateVersions']
            assert [item['VersionNumber'] for item in failures] == [1, 2, 99]
            assert all(item[key] == value and omitted not in item for item in failures)
            assert all(item['ResponseError']['Code'] == code and item['ResponseError']['Message'] for item in failures)
        foreign.close()
    assert ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions'] == before
    error('InvalidLaunchTemplateVersion.Malformed', ec2.delete_launch_template_versions, LaunchTemplateId=tid, Versions=['2', '$Latest'])
    assert ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions'] == before
    failure = ec2.delete_launch_template_versions(LaunchTemplateId=tid, Versions=['1'])['UnsuccessfullyDeletedLaunchTemplateVersions'][0]
    assert failure['ResponseError']['Code'] == 'unexpectedError'
    error('MissingParameter', ec2.delete_launch_template_versions, LaunchTemplateId=tid, Versions=[])
    ec2.delete_launch_template(LaunchTemplateId=tid)
