import base64
import http.client
import json
import os
import sqlite3
from pathlib import Path
from urllib.parse import urlencode

import dns.flags
import dns.message
import dns.rcode
import dns.rdatatype
import requests

from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ec2_cpu_options import instance
from test_ebs_attachments import network
from test_route53 import client, change, record
from test_route53_dns import values


def start(emulator, vm_tools):
    qemu,qemu_img,image=vm_tools
    return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',
                    '--dns-bind','127.0.0.1:0','--dns-account','999999999999',
                    executable=os.environ.get('AWS_MOCK_EC2_ROUTE53_BINARY'))


def lookup(connection,name,fetch=False):
    connection.request('GET','/lookup?'+urlencode({'name':name,'fetch':str(fetch).lower()}))
    response=connection.getresponse();body=json.loads(response.read());assert response.status==200,body
    assert body['metadata_checks']['failures']==0 and 'error' not in body,body
    return body


def packet(connection,name,kind='A',tcp=False,edns=False,server='169.254.169.253'):
    message=dns.message.make_query(name,kind,use_edns=edns,payload=4096)
    connection.request('POST','/packet',json.dumps({'packet':base64.b64encode(message.to_wire()).decode(),'tcp':tcp,'server':server}),{'Content-Type':'application/json'})
    response=connection.getresponse();body=json.loads(response.read());assert response.status==200,body
    answer=dns.message.from_wire(base64.b64decode(body['packet']))
    assert answer.id==message.id
    return answer


def ready(ec2,iid):
    body=json.loads(wait_application(instance(ec2,iid)['PublicIpAddress'],ec2,iid))
    assert 'nameserver 169.254.169.253' in body['resolv'],body
    assert body['metadata_checks']['failures']==0,body
    return body


def clear_zone(api,zone):
    rows=api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    entries=[('DELETE',r) for r in rows if r['Type'] not in ['NS','SOA']]
    if entries:change(api,zone,*entries)
    api.delete_hosted_zone(Id=zone)


def test_guest_private_dns_scope_live_records_protocols_flags_and_recovery(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);r53=client(endpoint)
    guests=[];networks=[];zones=[];connections=[]
    try:
        for address in ['127.0.0.1','127.0.0.2']:
            vpc,subnet,group=network(ec2);networks.append((vpc,subnet,group))
            ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':True})
            zone=r53.create_hosted_zone(Name='private.test',CallerReference=vpc,VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id'];zones.append((r53,zone))
            change(r53,zone,('CREATE',record('api.private.test',values=(address,),ttl=0)),('CREATE',record('alias.private.test','CNAME',('api.private.test.',),ttl=0)),('CREATE',record('v6.private.test','AAAA',('2001:db8::1',))),('CREATE',record('_db._tcp.private.test','SRV',('1 1 8080 api.private.test.',))))
            iid=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-route53/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId'];guests.append(iid)
        before=[ready(ec2,iid) for iid in guests]
        for iid in guests:connections.append(http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30))
        first,second=connections
        for connection,address,body in zip(connections,['127.0.0.1','127.0.0.2'],before):
            found=lookup(connection,'alias.private.test',fetch=True)
            assert found['addresses']==[address] and found['application']['identity']==body['identity'],found
            assert found['application']['pid']==body['pid']
        sock=first.sock
        change(r53,zones[0][1],('CREATE',record('external.private.test','CNAME',('example.com.',),ttl=0)))
        assert lookup(first,'external.private.test')['addresses']
        # Both protocols use the guest resolver. Unrelated names use the host's upstream.
        for tcp in [False,True]:
            for server in ['169.254.169.253','10.99.0.2','fd00:ec2::253']:
                assert values(packet(first,'api.private.test',tcp=tcp,server=server))=={'127.0.0.1'}
            assert values(packet(first,'v6.private.test','AAAA',tcp=tcp))=={'2001:db8::1'}
            assert values(packet(first,'_db._tcp.private.test','SRV',tcp=tcp))=={'1 1 8080 api.private.test.'}
            assert packet(first,'example.com',tcp=tcp).answer
            missing=packet(first,'absent.private.test',tcp=tcp)
            assert missing.rcode()==dns.rcode.NXDOMAIN and missing.authority[0].rdtype==dns.rdatatype.SOA and missing.authority[0].name.to_text()=='private.test.'
            empty=packet(first,'api.private.test','TXT',tcp=tcp)
            assert empty.rcode()==dns.rcode.NOERROR and not empty.answer and empty.authority
        large=record('large.private.test','TXT',tuple('"'+str(n)+'.'+'x'*180+'"' for n in range(16)))
        zone=zones[0][1];change(r53,zone,('CREATE',large))
        truncated=packet(first,'large.private.test','TXT')
        assert truncated.flags&dns.flags.TC and truncated.flags&dns.flags.RA and not truncated.flags&dns.flags.AA
        assert len(values(packet(first,'large.private.test','TXT',tcp=True)))==16
        assert len(values(packet(first,'large.private.test','TXT',edns=True)))==16
        change(r53,zone,('CREATE',record('missing-alias.private.test','CNAME',('absent.private.test.',))),('CREATE',record('loop.private.test','CNAME',('loop.private.test.',))))
        negative=packet(first,'missing-alias.private.test')
        assert negative.rcode()==dns.rcode.NXDOMAIN and values(negative)=={'absent.private.test.'} and negative.authority[0].name.to_text()=='private.test.'
        assert packet(first,'loop.private.test').rcode()==dns.rcode.SERVFAIL
        # Public data must not override a matching private parent, even if more specific.
        public=r53.create_hosted_zone(Name='deep.private.test',CallerReference='public-child')['HostedZone']['Id'];zones.append((r53,public))
        change(r53,public,('CREATE',record('app.deep.private.test',values=('192.0.2.9',))))
        assert packet(first,'app.deep.private.test').rcode()==dns.rcode.NXDOMAIN
        # Add a new private zone after boot, then remove it without guest replacement.
        added=r53.create_hosted_zone(Name='deep.private.test',CallerReference='private-child',VPC={'VPCRegion':'us-east-1','VPCId':networks[0][0]})['HostedZone']['Id'];zones.append((r53,added))
        change(r53,added,('CREATE',record('app.deep.private.test',values=('192.0.2.10',))))
        assert values(packet(first,'app.deep.private.test'))=={'192.0.2.10'}
        assert packet(second,'app.deep.private.test').rcode()==dns.rcode.NXDOMAIN
        clear_zone(r53,added);zones.remove((r53,added))
        assert packet(first,'app.deep.private.test').rcode()==dns.rcode.NXDOMAIN
        # A separate account's public zone must not leak into either guest scope.
        other=client(endpoint,key='222222222222')
        hidden=other.create_hosted_zone(Name='account-scope.invalid',CallerReference='other-account')['HostedZone']['Id'];zones.append((other,hidden))
        change(other,hidden,('CREATE',record('hidden.account-scope.invalid',values=('192.0.2.222',))))
        assert packet(first,'hidden.account-scope.invalid').rcode()==dns.rcode.NXDOMAIN
        # Settings are read per query. Disable private zones, then disable the resolver entirely.
        ec2.modify_vpc_attribute(VpcId=networks[0][0],EnableDnsHostnames={'Value':False})
        assert values(packet(first,'app.deep.private.test'))=={'192.0.2.9'}
        ec2.modify_vpc_attribute(VpcId=networks[0][0],EnableDnsSupport={'Value':False})
        assert packet(first,'example.com').rcode()==dns.rcode.SERVFAIL
        ec2.modify_vpc_attribute(VpcId=networks[0][0],EnableDnsSupport={'Value':True})
        ec2.modify_vpc_attribute(VpcId=networks[0][0],EnableDnsHostnames={'Value':True})
        private_ip=instance(ec2,guests[0])['PrivateIpAddress']
        change(r53,zone,('UPSERT',record('api.private.test',values=(private_ip,),ttl=0)))
        direct=lookup(first,'alias.private.test',fetch=True)
        assert direct['addresses']==[private_ip] and direct['application']['identity']==before[0]['identity'],direct
        change(r53,zone,('UPSERT',record('api.private.test',values=('127.0.0.3',),ttl=0)))
        found=lookup(first,'alias.private.test',fetch=True)
        assert found['addresses']==['127.0.0.3'] and found['application']['identity']==before[0]['identity'],found
        assert first.sock is sock and found['boot_id']==before[0]['boot_id'] and found['pid']==before[0]['pid']
        assert values(packet(second,'api.private.test'))=={'127.0.0.2'}
        # The bootstrap token selects the scope; the HTTP caller cannot pick another account/VPC.
        with sqlite3.connect(database) as db:
            attrs=json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE id=?",(guests[0],)).fetchone()[0])
        url=endpoint+'/__aws_mock/ec2/'+guests[0]+'/'+attrs['seedToken']+'/dns'
        wire=dns.message.make_query('api.private.test','A').to_wire()
        assert requests.post(url.replace(attrs['seedToken'],'wrong'),data=wire,timeout=5).status_code==404
        assert requests.get(url,timeout=5).status_code==405
        assert requests.post(url,data=b'x'*65536,timeout=5).status_code==413
        assert requests.post(url+'?tcp=wrong',data=wire,timeout=5).status_code==400
        assert values(dns.message.from_wire(requests.post(url,data=wire,timeout=5).content))=={'127.0.0.3'}
        for connection in connections:connection.close()
        connections.clear()
        # Persisted records and guest disks survive an abrupt emulator loss.
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        for iid,body,address in zip(guests,before,['127.0.0.3','127.0.0.2']):
            assert ready(ec2,iid)['identity']==body['identity']
            connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30);connections.append(connection)
            assert lookup(connection,'alias.private.test',fetch=True)['addresses']==[address]
    finally:
        for connection in connections:connection.close()
        for iid in guests:ec2.terminate_instances(InstanceIds=[iid],Force=True)
        for api,zone in reversed(zones):clear_zone(api,zone)
        for vpc,subnet,group in networks:
            ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_dns_module_changes_preserve_guest_disks_and_existing_bootstrap(emulator,vm_tools):
    import pytest
    binary=os.environ.get('AWS_MOCK_EC2_BINARY')
    if not binary:pytest.skip('An EC2-only executable is required for module transitions')
    qemu,qemu_img,image=vm_tools
    def bare():return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=binary)
    process,endpoint,_=bare();ec2=ec2_client(endpoint);r53=client(endpoint)
    vpc,subnet,group=network(ec2);ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':True})
    guests=[];zone=None;with_dns=False
    def launch():
        iid=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],UserData=Path('tests/terraform/ec2-route53/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId']
        guests.append(iid);return iid
    def host_dns(iid):
        body=json.loads(wait_application(instance(ec2,iid)['PublicIpAddress'],ec2,iid))
        assert 'nameserver 10.99.0.2' in body['resolv'] and '169.254.169.253' not in body['resolv'],body
        assert body['metadata_checks']['failures']==0,body
        connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30)
        try:assert lookup(connection,'example.com')['addresses']
        finally:connection.close()
        return body['identity']
    try:
        # This guest never received the Route 53 transport. Adding the module
        # must not silently change it to an unusable nameserver.
        legacy=launch();identity=host_dns(legacy)
        process.kill();process.wait(timeout=15);process,_,_=start(emulator,vm_tools);with_dns=True
        assert host_dns(legacy)==identity
        ec2.terminate_instances(InstanceIds=[legacy],Force=True)
        zone=r53.create_hosted_zone(Name='modules.internal',CallerReference='modules',VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id']
        change(r53,zone,('CREATE',record('api.modules.internal',values=('127.0.0.1',),ttl=0)))
        current=launch();before=ready(ec2,current)
        connection=http.client.HTTPConnection(instance(ec2,current)['PublicIpAddress'],8080,timeout=30)
        try:assert lookup(connection,'api.modules.internal',fetch=True)['application']['identity']==before['identity']
        finally:connection.close()
        process.kill();process.wait(timeout=15);process,_,_=bare();with_dns=False
        assert host_dns(current)==before['identity']
        process.kill();process.wait(timeout=15);process,_,_=start(emulator,vm_tools);with_dns=True
        assert ready(ec2,current)['identity']==before['identity']
        connection=http.client.HTTPConnection(instance(ec2,current)['PublicIpAddress'],8080,timeout=30)
        try:assert lookup(connection,'api.modules.internal',fetch=True)['application']['identity']==before['identity']
        finally:connection.close()
    finally:
        if not with_dns:
            process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        for iid in guests:ec2.terminate_instances(InstanceIds=[iid],Force=True)
        if zone:clear_zone(r53,zone)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
