"""Real Kubernetes service DNS and independent VPC DNS retain their owners."""
import hashlib
import os
import socket
import sqlite3
import subprocess

import dns.message
import dns.query
import dns.rcode
import pytest

from test_discovered_logs import services
from test_eks import client, docker, kubernetes, network, wait
from test_eks_nodegroups import eventually
from test_eks_pod_identity import create
from test_eks_discovered_pods import runtime_environment
from test_route53 import change, record
from test_route53_dns import values
from test_route53resolver_dns import authority, rule
from test_service_discovery import publish


@pytest.fixture
def cluster(services, tmp_path):
    if os.environ.get('AWS_MOCK_TEST_EKS') != '1':
        pytest.skip('Set AWS_MOCK_TEST_EKS=1 with the selected EKS runtime installed')
    _, ec2_endpoint, _ = services('ec2')
    route53_process, route53_endpoint, _ = services('route53')
    resolver_process, resolver_endpoint, _ = services('route53resolver')
    process, endpoint, database = services('eks', bind='0.0.0.0')
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    api = client(endpoint)
    try:
        api.create_cluster(**network(ec2_endpoint))
        active = wait(api, 'ACTIVE', timeout=600)
        admin, server = kubernetes(endpoint, tmp_path)
        pod = create(admin, server, {'apiVersion':'v1','kind':'Pod','metadata':{'name':'dns-probe'},
            'spec':{'terminationGracePeriodSeconds':1,'containers':[
                {'name':'app','image':'public.ecr.aws/docker/library/busybox:1.37',
                 'command':['sh','-c','sleep 3600']}]}})
        eventually(lambda: admin.get(server+'/api/v1/namespaces/default/pods/dns-probe', timeout=15).json()['status']['phase']=='Running', timeout=300)
        yield dict(process=process, endpoint=endpoint, database=database, api=api, active=active,
            admin=admin, server=server, pod=pod, ec2=client(ec2_endpoint,'ec2'),
            route53=client(route53_endpoint,'route53'), resolver=client(resolver_endpoint,'route53resolver'),
            route53_process=route53_process, resolver_process=resolver_process)
    finally:
        services.stop()
        if os.environ.get('AWS_MOCK_EKS_NATIVE') != 'true':
            ids = docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
            if ids: docker('rm','-fv',*ids)
            volumes = docker('volume','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
            if volumes: docker('volume','rm',*volumes)
            networks = docker('network','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
            if networks: docker('network','rm',*networks)


def port(cluster):
    with sqlite3.connect(cluster['database']) as db:
        return db.execute("SELECT json_extract(internal,'$.dns.port') FROM eks_clusters").fetchone()[0]


def query(cluster, name, tcp=False, kind='A'):
    request = dns.message.make_query(name,kind)
    response = (dns.query.tcp if tcp else dns.query.udp)(request,'127.0.0.1',port=port(cluster),timeout=10)
    assert response.id == request.id and response.question == request.question
    return response


def pod_lookup(cluster, name):
    admin = cluster['admin']
    result = subprocess.run(['kubectl','--kubeconfig=/dev/null','--server='+cluster['server'],
        '--certificate-authority='+admin.verify,'--client-certificate='+admin.cert[0],
        '--client-key='+admin.cert[1],'--namespace=default','--request-timeout=15s',
        'exec','dns-probe','--','nslookup','-type=A','-timeout=2',name],
        text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=30)
    return result.returncode, result.stdout


@pytest.mark.parametrize("runtime_environment", ["address", "docker-host"], indirect=True)
def test_pod_private_dns_forwarding_scope_outages_and_restart(cluster, services, authority, tmp_path, runtime_environment):
    c = cluster
    api, resolver = c['route53'], c['resolver']
    vpc = c['active']['resourcesVpcConfig']['vpcId']
    zone = api.create_hosted_zone(Name='eks.private.test',CallerReference='eks',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    change(api,zone,('CREATE',record('app.eks.private.test',values=('192.0.2.10',),ttl=0)),
        ('CREATE',record('alias.eks.private.test','CNAME',('app.eks.private.test.',),ttl=0)))
    for tcp in [False,True]:
        assert values(query(c,'app.eks.private.test',tcp)) == {'192.0.2.10'}
        assert values(query(c,'alias.eks.private.test',tcp)) == {'app.eks.private.test.','192.0.2.10'}
        assert query(c,'missing.eks.private.test',tcp).rcode() == dns.rcode.NXDOMAIN
    kubernetes_ip = c['admin'].get(c['server']+'/api/v1/namespaces/default/services/kubernetes',timeout=15).json()['spec']['clusterIP']
    assert kubernetes_ip in pod_lookup(c,'kubernetes.default.svc.cluster.local')[1]
    assert '192.0.2.10' in pod_lookup(c,'app.eks.private.test')[1]
    other_vpc = c['ec2'].create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    private = api.create_hosted_zone(Name='scope.eks.private.test',CallerReference='scope',VPC={'VPCId':other_vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    change(api,private,('CREATE',record('app.scope.eks.private.test',values=('192.0.2.11',),ttl=0)))
    assert query(c,'app.scope.eks.private.test').rcode() == dns.rcode.NXDOMAIN
    api.associate_vpc_with_hosted_zone(HostedZoneId=private,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    assert values(query(c,'app.scope.eks.private.test')) == {'192.0.2.11'}
    api.disassociate_vpc_from_hosted_zone(HostedZoneId=private,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    assert query(c,'app.scope.eks.private.test').rcode() == dns.rcode.NXDOMAIN
    foreign = client(services.endpoints['route53'],'route53',account='111122223333')
    hidden = foreign.create_hosted_zone(Name='hidden.eks.private.test',CallerReference='foreign')['HostedZone']['Id']
    change(foreign,hidden,('CREATE',record('app.hidden.eks.private.test',values=('192.0.2.99',))))
    assert query(c,'app.hidden.eks.private.test').rcode() == dns.rcode.NXDOMAIN

    target = authority('192.0.2.20',mode='truncated')
    forward = rule(resolver,vpc,'eks.private.test',[target['target']])
    rule(resolver,vpc,'app.eks.private.test',kind='SYSTEM',name='system')
    assert values(query(c,'forward.eks.private.test')) == {'192.0.2.20'}
    assert ('forward.eks.private.test.',True) in target['queries']
    assert values(query(c,'app.eks.private.test')) == {'192.0.2.10'}
    assert '192.0.2.20' in pod_lookup(c,'forward.eks.private.test')[1]
    resolver.disassociate_resolver_rule(ResolverRuleId=forward['Id'],VPCId=vpc)
    assert query(c,'forward.eks.private.test').rcode() == dns.rcode.NXDOMAIN
    change(api,zone,('UPSERT',record('app.eks.private.test',values=('192.0.2.30',),ttl=0)))
    eventually(lambda:'192.0.2.30' in pod_lookup(c,'app.eks.private.test')[1],timeout=30)

    # Lost DNS owners fail closed. Kubernetes service discovery remains local.
    c['route53_process'].kill();c['route53_process'].wait(timeout=15)
    assert query(c,'app.eks.private.test').rcode() == dns.rcode.SERVFAIL
    eventually(lambda:pod_lookup(c,'app.eks.private.test')[0] != 0,timeout=30)
    assert kubernetes_ip in pod_lookup(c,'kubernetes.default.svc.cluster.local')[1]
    services('route53')
    assert values(query(c,'app.eks.private.test')) == {'192.0.2.30'}
    c['resolver_process'].kill();c['resolver_process'].wait(timeout=15)
    assert query(c,'app.eks.private.test').rcode() == dns.rcode.SERVFAIL
    services('route53resolver')
    assert values(query(c,'app.eks.private.test')) == {'192.0.2.30'}
    publish(tmp_path,{k:v for k,v in services.endpoints.items() if k!='route53'})
    assert query(c,'app.eks.private.test').rcode() == dns.rcode.SERVFAIL
    publish(tmp_path,services.endpoints)

    saved = port(c)
    c['process'].kill();c['process'].wait(timeout=15)
    process, endpoint, _ = services('eks',bind='0.0.0.0')
    assert endpoint == c['endpoint']
    eventually(lambda:c['admin'].get(c['server']+'/readyz',timeout=10).status_code==200,timeout=600)
    eventually(lambda: not c['api'].describe_cluster(name='app')['cluster']['health']['issues'])
    assert port(c) == saved
    eventually(lambda:'192.0.2.30' in pod_lookup(c,'app.eks.private.test')[1],timeout=180)
    assert c['admin'].get(c['server']+'/api/v1/namespaces/default/pods/dns-probe',timeout=15).json()['metadata']['uid'] == c['pod']['metadata']['uid']
    with sqlite3.connect(c['database']) as db:
        assert db.execute('SELECT account,region,vpc FROM dns_route53_bindings').fetchall() == [('000000000000','us-east-1',vpc)]
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','route53_zones','resolver_rules')").fetchall()
    # A custom forwarder belongs to the user; reconciliation must not overwrite it.
    url = c['server']+'/api/v1/namespaces/kube-system/configmaps/coredns'
    original = c['admin'].get(url,timeout=15).json()
    target = original['metadata']['annotations']['aws-emulated.eks.dns-upstream']
    changed = original['data']['Corefile'].replace('forward . '+target,'forward . 192.0.2.200')
    response = c['admin'].patch(url,headers={'Content-Type':'application/merge-patch+json'},
        json={'data':{'Corefile':changed}},timeout=15)
    response.raise_for_status()
    eventually(lambda:any('another controller' in i['message'] for i in c['api'].describe_cluster(name='app')['cluster']['health']['issues']))
    assert c['admin'].get(url,timeout=15).json()['data']['Corefile'] == changed
    c['admin'].patch(url,headers={'Content-Type':'application/merge-patch+json'},json={'data':original['data']},timeout=15).raise_for_status()
    eventually(lambda:not c['api'].describe_cluster(name='app')['cluster']['health']['issues'])
    # A saved port collision is reported and retried, never silently reassigned.
    process.kill();process.wait(timeout=15)
    with socket.socket() as occupied:
        occupied.bind(('0.0.0.0',saved));occupied.listen()
        services('eks',bind='0.0.0.0')
        eventually(lambda:any('Cannot bind EKS DNS endpoint' in i['message'] for i in c['api'].describe_cluster(name='app')['cluster']['health']['issues']),timeout=600)
        assert port(c) == saved
    eventually(lambda:not c['api'].describe_cluster(name='app')['cluster']['health']['issues'])
    assert values(query(c,'app.eks.private.test')) == {'192.0.2.30'}
    c['api'].delete_cluster(name='app');wait(c['api'],'DELETED')
    with pytest.raises(OSError):socket.create_connection(('127.0.0.1',saved),timeout=1)
