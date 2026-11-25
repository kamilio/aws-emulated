import base64
from pathlib import Path

import requests
from test_ec2_metadata import profile
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_sns import client
from test_launch_templates import error


def test_real_guest_from_template_overrides_tags_and_idempotent_resolution(emulator,vm_tools):
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);profile(client(endpoint,'iam'),'template-role')
    vpc=ec2.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.91.0.0/24')['Subnet']['SubnetId']
    group=ec2.create_security_group(GroupName='template-app',Description='Template application',VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    script=Path('tests/terraform/instance-profile/user-data.sh').read_text()
    data={'ImageId':AMI,'InstanceType':'t3.small','UserData':base64.b64encode(script.encode()).decode(),'IamInstanceProfile':{'Name':'template-role'},'MetadataOptions':{'HttpTokens':'required'},'NetworkInterfaces':[{'DeviceIndex':0,'SubnetId':subnet,'Groups':[group],'AssociatePublicIpAddress':True}],'TagSpecifications':[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'template'},{'Key':'Inherited','Value':'yes'}]},{'ResourceType':'volume','Tags':[{'Key':'Storage','Value':'root'}]},{'ResourceType':'network-interface','Tags':[{'Key':'Role','Value':'primary'}]}]}
    tid=ec2.create_launch_template(LaunchTemplateName='guest-template',LaunchTemplateData=data)['LaunchTemplate']['LaunchTemplateId']
    arguments={'MinCount':1,'MaxCount':1,'LaunchTemplate':{'LaunchTemplateId':tid},'InstanceType':'t3.micro','ClientToken':'template-launch-retry','TagSpecifications':[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'request'}]}]}
    instance=ec2.run_instances(**arguments)['Instances'][0];iid=instance['InstanceId']
    try:
        assert instance['InstanceType']=='t3.micro'
        assert instance['MetadataOptions']['HttpTokens']=='required'
        eni=instance['NetworkInterfaces'][0]['NetworkInterfaceId']
        assert ec2.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces'][0]['TagSet']==[{'Key':'Role','Value':'primary'}]
        assert instance['IamInstanceProfile']['Arn'].endswith('/template-role')
        assert {t['Key']:t['Value'] for t in instance['Tags']}=={'Name':'request','Inherited':'yes','aws:ec2launchtemplate:id':tid,'aws:ec2launchtemplate:version':'1'}
        error('InvalidParameterValue',ec2.create_tags,Resources=[iid],Tags=[{'Key':'aws:ec2launchtemplate:version','Value':'99'}])
        error('InvalidParameterValue',ec2.delete_tags,Resources=[iid],Tags=[{'Key':'aws:ec2launchtemplate:id'}])
        volume=instance['BlockDeviceMappings'][0]['Ebs']['VolumeId']
        assert ec2.describe_volumes(VolumeIds=[volume])['Volumes'][0]['Tags']==[{'Key':'Storage','Value':'root'}]
        assert wait_application(instance['PublicIpAddress'],ec2,iid).startswith('Terraform launched')
        session=requests.Session();session.trust_env=False
        assert session.get('http://'+instance['PublicIpAddress']+':8080/identity.json',timeout=5).json()['instanceId']==iid
        ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'InstanceType':'t3.small'})
        ec2.modify_launch_template(LaunchTemplateId=tid,DefaultVersion='2')
        assert ec2.run_instances(**arguments)['Instances'][0]['InstanceId']==iid
        ec2.delete_launch_template(LaunchTemplateId=tid)
        process.kill();process.wait(timeout=10);emulator()
        assert {t['Key']:t['Value'] for t in ec2.run_instances(**arguments)['Instances'][0]['Tags']}['aws:ec2launchtemplate:version']=='1'
        assert wait_application(instance['PublicIpAddress'],ec2,iid).startswith('Terraform launched')
    finally:
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
        for template in ec2.describe_launch_templates()['LaunchTemplates']:
            ec2.delete_launch_template(LaunchTemplateId=template['LaunchTemplateId'])
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
