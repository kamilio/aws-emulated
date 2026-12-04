"""Native EC2 guest DNS uses independent Route 53 and Resolver owners."""
import http.client
import os
from pathlib import Path
import sqlite3

import dns.flags
import dns.rcode

from test_discovered_logs import services
from test_instances import AMI, ec2_client, vm_tools
from test_ec2_cpu_options import instance
from test_ec2_route53 import ready, packet, lookup
from test_ebs_attachments import network
from test_route53 import client as route53, change, record
from test_route53_dns import values
from test_route53resolver_dns import authority, rule
from test_rds import client
from test_service_discovery import publish


def test_native_guest_independent_zones_rules_scope_outage_and_module_changes(emulator, services, vm_tools, authority, tmp_path):
    qemu, qemu_img, image = vm_tools
    args = ('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--service-endpoints',str(tmp_path/'endpoints.json'))
    source, endpoint, database = emulator(*args,executable=os.environ['AWS_MOCK_EC2_BINARY'])
    services.endpoints['ec2'] = endpoint
    owner, remote, _ = services('route53')
    _, resolver_endpoint, _ = services('route53resolver')
    api, ec2 = route53(remote), ec2_client(endpoint)
    vpc, subnet, group = network(ec2)
    ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':True})
    zone = api.create_hosted_zone(Name='private.test',CallerReference='private',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    public = api.create_hosted_zone(Name='deep.private.test',CallerReference='public')['HostedZone']['Id']
    change(api,zone,('CREATE',record('api.private.test',values=('127.0.0.1',),ttl=0)),
           ('CREATE',record('alias.private.test','CNAME',('api.private.test.',),ttl=0)),
           ('CREATE',record('v6.private.test','AAAA',('2001:db8::1',))),
           ('CREATE',record('_db._tcp.private.test','SRV',('1 1 8080 api.private.test.',))),
           ('CREATE',record('large.private.test','TXT',tuple('"'+str(i)+'x'*180+'"' for i in range(16)))))
    change(api,public,('CREATE',record('app.deep.private.test',values=('192.0.2.9',))))
    iid = ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],
        UserData=Path('tests/terraform/ec2-route53/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId']
    connection = None
    def connect():return http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30)
    try:
        original = ready(ec2,iid); connection = connect()
        native = instance(ec2,iid)
        for tcp in [False,True]:
            reply = packet(connection,'api.private.test',tcp=tcp)
            assert values(reply) == {'127.0.0.1'} and reply.flags & dns.flags.RA and not reply.flags & dns.flags.AA
            assert values(packet(connection,'alias.private.test',tcp=tcp)) == {'api.private.test.','127.0.0.1'}
            assert values(packet(connection,'v6.private.test','AAAA',tcp=tcp)) == {'2001:db8::1'}
            assert values(packet(connection,'_db._tcp.private.test','SRV',tcp=tcp)) == {'1 1 8080 api.private.test.'}
            assert values(packet(connection,native['PrivateDnsName'],tcp=tcp)) == {native['PrivateIpAddress']}
            negative = packet(connection,'absent.private.test',tcp=tcp)
            assert negative.rcode() == dns.rcode.NXDOMAIN and negative.authority
            assert packet(connection,'api.private.test','TXT',tcp=tcp).rcode() == dns.rcode.NOERROR
        assert lookup(connection,'alias.private.test',fetch=True)['application']['identity'] == original['identity']
        assert packet(connection,'large.private.test','TXT').flags & dns.flags.TC
        assert len(values(packet(connection,'large.private.test','TXT',tcp=True))) == 16
        assert len(values(packet(connection,'large.private.test','TXT',edns=True))) == 16
        assert packet(connection,'app.deep.private.test').rcode() == dns.rcode.NXDOMAIN
        ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':False})
        assert values(packet(connection,'app.deep.private.test')) == {'192.0.2.9'}
        ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':True})
        # Public records in another account never enter the guest's DNS scope.
        other = route53(remote,key='111122223333')
        hidden = other.create_hosted_zone(Name='scope.private.test',CallerReference='other')['HostedZone']['Id']
        change(other,hidden,('CREATE',record('hidden.scope.private.test',values=('192.0.2.111',))))
        assert packet(connection,'hidden.scope.private.test').rcode() == dns.rcode.NXDOMAIN
        # A more-specific private zone belongs to another VPC until associated live.
        second = ec2.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
        scoped = api.create_hosted_zone(Name='scope.private.test',CallerReference='scoped',VPC={'VPCId':second,'VPCRegion':'us-east-1'})['HostedZone']['Id']
        change(api,scoped,('CREATE',record('app.scope.private.test',values=('127.0.0.2',))))
        assert packet(connection,'app.scope.private.test').rcode() == dns.rcode.NXDOMAIN
        api.associate_vpc_with_hosted_zone(HostedZoneId=scoped,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
        assert values(packet(connection,'app.scope.private.test')) == {'127.0.0.2'}
        api.disassociate_vpc_from_hosted_zone(HostedZoneId=scoped,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
        assert packet(connection,'app.scope.private.test').rcode() == dns.rcode.NXDOMAIN
        # Forwarding overrides independent hosted zones; SYSTEM restores them.
        resolver = client(resolver_endpoint,'route53resolver'); target = authority('127.0.0.3')
        forward = rule(resolver,vpc,'private.test',[target['target']])
        rule(resolver,vpc,'deep.private.test',kind='SYSTEM',name='system')
        assert values(packet(connection,'api.private.test')) == {'127.0.0.3'}
        assert packet(connection,'app.deep.private.test').rcode() == dns.rcode.NXDOMAIN
        resolver.disassociate_resolver_rule(ResolverRuleId=forward['Id'],VPCId=vpc)
        assert values(packet(connection,'api.private.test')) == {'127.0.0.1'}
        # Each CNAME hop can move between independent zones and forwarding targets.
        forward = rule(resolver,vpc,'forward.private.test',[target['target']],name='alias-target')
        change(api,zone,('CREATE',record('out.private.test','CNAME',('app.forward.private.test.',))),
               ('CREATE',record('instance.private.test','CNAME',(native['PrivateDnsName']+'.',))))
        assert values(packet(connection,'out.private.test')) == {'app.forward.private.test.','127.0.0.3'}
        assert native['PrivateIpAddress'] in values(packet(connection,'instance.private.test'))
        target['mode']='alias';target['value']='api.private.test.'
        assert values(packet(connection,'back.forward.private.test')) == {'api.private.test.','127.0.0.1'}
        # A remote private zone can override generated instance names, including NODATA.
        override = api.create_hosted_zone(Name=native['PrivateDnsName'],CallerReference='instance-override',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
        override_record = record(native['PrivateDnsName'],values=('127.0.0.5',))
        change(api,override,('CREATE',override_record))
        assert values(packet(connection,native['PrivateDnsName'])) == {'127.0.0.5'}
        change(api,override,('DELETE',override_record))
        negative = packet(connection,native['PrivateDnsName'])
        assert negative.rcode() == dns.rcode.NOERROR and not negative.answer and negative.authority
        api.delete_hosted_zone(Id=override)
        assert values(packet(connection,native['PrivateDnsName'])) == {native['PrivateIpAddress']}
        # A lost authoritative owner cannot be replaced by public recursion.
        owner.kill();owner.wait(timeout=10)
        assert packet(connection,'api.private.test').rcode() == dns.rcode.SERVFAIL
        assert packet(connection,native['PrivateDnsName']).rcode() == dns.rcode.SERVFAIL
        owner, _, _ = services('route53')
        assert values(packet(connection,'api.private.test')) == {'127.0.0.1'}
        publish(tmp_path,{'ec2':endpoint,'route53resolver':resolver_endpoint})
        assert packet(connection,'api.private.test').rcode() == dns.rcode.SERVFAIL
        assert packet(connection,native['PrivateDnsName']).rcode() == dns.rcode.SERVFAIL
        publish(tmp_path,services.endpoints)
        # Adding a module does not replace the selected independent catalog.
        connection.close();connection=None;source.kill();source.wait(timeout=15)
        source, _, _ = emulator(*args,executable=os.environ['AWS_MOCK_EC2_ROUTE53_BINARY'])
        assert ready(ec2,iid)['identity'] == original['identity'];connection=connect()
        local = route53(endpoint)
        conflict = local.create_hosted_zone(Name='private.test',CallerReference='local',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
        change(local,conflict,('CREATE',record('api.private.test',values=('192.0.2.99',))))
        assert values(packet(connection,'api.private.test')) == {'127.0.0.1'}
        change(api,zone,('UPSERT',record('api.private.test',values=('127.0.0.2',),ttl=0)))
        assert lookup(connection,'alias.private.test',fetch=True)['application']['identity'] == original['identity']
        assert values(packet(connection,'api.private.test')) == {'127.0.0.2'}
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT account,region,vpc FROM dns_route53_bindings').fetchall() == [('000000000000','us-east-1',vpc)]
        owner.kill();owner.wait(timeout=10)
        assert packet(connection,'api.private.test').rcode() == dns.rcode.SERVFAIL
        services('route53')
        assert values(packet(connection,'api.private.test')) == {'127.0.0.2'}
    finally:
        if connection:connection.close()
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
