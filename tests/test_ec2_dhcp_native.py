import json
import http.client
import time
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
    server='127.0.0.2' if domain=='staging.internal' else '127.0.0.1'
    assert 'nameserver '+server in body['resolv'] and 'search '+domain in body['resolv'],body
    assert body.get('metadata_status')==403 and body['metadata_checks']['failures']==0,body
    assert ['api.'+domain,server] in body['queries'],body
    return body['identity']


def live_dns(connection,before,domain,address):
    server='127.0.0.2' if domain=='staging.internal' else '127.0.0.1'
    sock=connection.sock
    deadline=time.monotonic()+90
    while time.monotonic()<deadline:
        connection.request('GET','/')
        response=connection.getresponse();assert response.status==200
        body=json.loads(response.read())
        assert connection.sock is sock and sock is not None
        assert all(body[k]==before[k] for k in ['identity','boot_id','pid','networkd_pid']),body
        assert body['metadata_status']==403 and body['metadata_checks']['failures']==0,body
        if body.get('resolved')==address and not body['pending_dns'] and 'nameserver '+server in body['resolv'] and 'search '+domain in body['resolv']:
            assert ['api.'+domain,server] in body['queries'],body
            assert body['metadata_checks']['requests']>before['metadata_checks']['requests'],body
            return body
        time.sleep(1)
    raise AssertionError(body)


def test_guest_custom_resolver_search_domain_restart_and_reassociation(emulator,vm_tools):
    process,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vid=ec2.describe_vpcs()['Vpcs'][0]['VpcId']
    options=[]
    for domain,server in [('development.internal','127.0.0.1'),('staging.internal','127.0.0.2'),('--help','127.0.0.1')]:
        options.append(ec2.create_dhcp_options(DhcpConfigurations=configurations(domain_name=domain,domain_name_servers=server))['DhcpOptions']['DhcpOptionsId'])
    ec2.associate_dhcp_options(DhcpOptionsId=options[0],VpcId=vid)
    ec2.authorize_security_group_ingress(GroupName='default',IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    iid=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-dhcp-guest/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId']
    try:
        identity=guest_dns(ec2,iid,'development.internal','203.0.113.77')
        connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=10)
        try:
            connection.request('GET','/');before=json.loads(connection.getresponse().read())
            sock=connection.sock
            connection.request('POST','/reject-reload');response=connection.getresponse();response.read();assert response.status==204
            ec2.associate_dhcp_options(DhcpOptionsId=options[1],VpcId=vid)
            deadline=time.monotonic()+90
            while time.monotonic()<deadline:
                connection.request('GET','/');body=json.loads(connection.getresponse().read())
                assert connection.sock is sock
                assert all(body[k]==before[k] for k in ['identity','boot_id','pid','networkd_pid']),body
                assert body['resolved']=='203.0.113.77' and body['metadata_status']==403 and body['metadata_checks']['failures']==0,body
                if body['failed_reloads']>before['failed_reloads'] and body['pending_dns']:break
                time.sleep(1)
            else:raise AssertionError(body)
            connection.request('POST','/allow-reload');response=connection.getresponse();response.read();assert response.status==204
            # No further association write: the timer must retry the saved settings.
            assert live_dns(connection,before,'staging.internal','203.0.113.88')['identity']==identity
            # Domain values must reach the DNS setter without CLI option parsing.
            ec2.associate_dhcp_options(DhcpOptionsId=options[2],VpcId=vid)
            assert live_dns(connection,before,'--help','203.0.113.77')['identity']==identity
            ec2.associate_dhcp_options(DhcpOptionsId=options[0],VpcId=vid)
            assert live_dns(connection,before,'development.internal','203.0.113.77')['identity']==identity
        finally:connection.close()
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
