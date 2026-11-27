import json
import requests
from pathlib import Path

from test_instances import vm_tools, AMI, ec2_client, wait_application
from test_ec2_cpu_options import start, instance
from test_ec2_defaults import cleanup
from test_ec2_dhcp import configurations


def guest_dns(ec2,iid,domain,address):
    body=json.loads(wait_application(instance(ec2,iid)['PublicIpAddress'],ec2,iid))
    if body.get('resolved')!=address:
        with requests.Session() as session:
            session.trust_env=False
            diagnostic=session.get('http://'+instance(ec2,iid)['PublicIpAddress']+':8080/debug',timeout=10).json()
        print(json.dumps(diagnostic,indent=2))
        assert body.get('resolved')==address,diagnostic
    assert 'nameserver 127.0.0.1' in body['resolv'] and 'search '+domain in body['resolv'],body
    assert body.get('metadata_status')==403,body
    assert 'api.'+domain in body['queries'],body
    return body['identity']


def test_guest_custom_resolver_search_domain_restart_and_reassociation(emulator,vm_tools):
    process,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vid=ec2.describe_vpcs()['Vpcs'][0]['VpcId']
    options=[]
    for domain in ['development.internal','staging.internal']:
        options.append(ec2.create_dhcp_options(DhcpConfigurations=configurations(domain_name=domain,domain_name_servers='127.0.0.1'))['DhcpOptions']['DhcpOptionsId'])
    ec2.associate_dhcp_options(DhcpOptionsId=options[0],VpcId=vid)
    ec2.authorize_security_group_ingress(GroupName='default',IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    iid=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-dhcp-guest/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId']
    try:
        identity=guest_dns(ec2,iid,'development.internal','203.0.113.77')
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert guest_dns(ec2,iid,'development.internal','203.0.113.77')==identity
        ec2.stop_instances(InstanceIds=[iid],Force=True)
        ec2.associate_dhcp_options(DhcpOptionsId=options[1],VpcId=vid)
        ec2.start_instances(InstanceIds=[iid])
        assert guest_dns(ec2,iid,'staging.internal','203.0.113.88')==identity
    finally:
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
        cleanup(ec2,vid)
        for did in options:ec2.delete_dhcp_options(DhcpOptionsId=did)
