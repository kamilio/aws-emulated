import json
import os
import re
import sqlite3
import subprocess

import pytest
from test_eks import client, network, rejects, runtime, start, wait
from test_eks_nodegroups import eventually, group_wait, nodes, pod, pod_wait, setup


def group(ec2, identity):
    return ec2.describe_security_groups(GroupIds=[identity])['SecurityGroups'][0]


def rules(ec2, identity):
    return ec2.describe_security_group_rules(Filters=[{'Name':'group-id','Values':[identity]}])['SecurityGroupRules']


def defaults(ec2, cluster, internet=True):
    identity=cluster['resourcesVpcConfig']['clusterSecurityGroupId']
    value=group(ec2,identity)
    assert re.fullmatch(r'eks-cluster-sg-'+re.escape(cluster['name'])+r'-\d{10}',value['GroupName'])
    assert value['VpcId']==cluster['resourcesVpcConfig']['vpcId']
    tags={t['Key']:t['Value'] for t in value['Tags']}
    assert tags['Name']==value['GroupName']
    assert tags['aws:eks:cluster-name']==cluster['name']
    assert tags['kubernetes.io/cluster/'+cluster['name']]=='owned'
    actual=rules(ec2,identity)
    peers=[r for r in actual if r.get('ReferencedGroupInfo',{}).get('GroupId')==identity]
    assert len(peers)==2 and {r['IsEgress'] for r in peers}=={False,True}
    assert all(r['IpProtocol']=='-1' and r['ReferencedGroupInfo']['UserId']==value['OwnerId'] for r in peers)
    assert all(r['Description']=='Allows EFA traffic, which is not matched by CIDR rules.' for r in peers)
    assert len(actual)==(3 if internet else 2)
    assert any(r.get('CidrIpv4')=='0.0.0.0/0' and r['IsEgress'] for r in actual)==internet
    return identity


def test_security_group_defaults_scopes_repair_atomicity_and_restart(emulator):
    process,endpoint,database=start(emulator,'--docker','/nonexistent/eks-docker')
    api=client(endpoint);ec2=client(endpoint,'ec2');request=network(endpoint)
    initial=ec2.describe_security_groups()['SecurityGroups']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cluster_insert BEFORE INSERT ON eks_clusters BEGIN SELECT RAISE(FAIL,'injected cluster creation failure'); END")
    rejects(api.create_cluster,'InternalError',**request)
    assert ec2.describe_security_groups()['SecurityGroups']==initial
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_cluster_insert')
    first=api.create_cluster(**request,clientRequestToken='create')['cluster']
    identity=defaults(ec2,first)
    assert first['resourcesVpcConfig']['securityGroupIds']==request['resourcesVpcConfig']['securityGroupIds']
    assert api.create_cluster(**request,clientRequestToken='create')['cluster']['resourcesVpcConfig']['clusterSecurityGroupId']==identity
    second=api.create_cluster(**dict(request,name='second'))['cluster'];other=defaults(ec2,second)
    assert other!=identity
    for foreign in [client(endpoint,'ec2',account='111111111111'),client(endpoint,'ec2',region='eu-west-1')]:
        rejects(foreign.describe_security_groups,'InvalidGroup.NotFound',GroupIds=[identity])
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        scoped=client(endpoint,'ec2',account=account,region=region)
        vpc=scoped.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
        subnets=[scoped.create_subnet(VpcId=vpc,CidrBlock=f'10.92.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
        other_api=client(endpoint,account=account,region=region)
        other_cluster=other_api.create_cluster(name='app',roleArn=f'arn:aws:iam::{account}:role/cluster',resourcesVpcConfig={'subnetIds':subnets})['cluster']
        other_id=defaults(scoped,other_cluster)
        assert other_id!=identity and group(scoped,other_id)['OwnerId']==account
        rejects(scoped.delete_security_group,'DependencyViolation',GroupId=other_id)
    rejects(ec2.delete_security_group,'DependencyViolation',GroupId=identity)
    wait(api,'FAILED')
    ec2.create_tags(Resources=[identity],Tags=[{'Key':'Name','Value':'custom'},{'Key':'application','Value':'keep'}])
    ec2.delete_tags(Resources=[identity],Tags=[{'Key':'kubernetes.io/cluster/app'}])
    for egress,operation in [(True,ec2.revoke_security_group_egress),(False,ec2.revoke_security_group_ingress)]:
        operation(GroupId=identity,SecurityGroupRuleIds=[r['SecurityGroupRuleId'] for r in rules(ec2,identity) if r['IsEgress']==egress])
    before=group(ec2,identity)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cluster_rule BEFORE INSERT ON ec2_resources WHEN NEW.kind='security-group-rule' BEGIN SELECT RAISE(FAIL,'injected rule creation failure'); END")
    rejects(api.update_cluster_config,'InternalError',name='app',deletionProtection=False,clientRequestToken='repair')
    assert group(ec2,identity)==before and rules(ec2,identity)==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_cluster_rule')
    result=api.update_cluster_config(name='app',deletionProtection=False,clientRequestToken='repair')
    defaults(ec2,api.describe_cluster(name='app')['cluster'],internet=False)
    assert {'Key':'application','Value':'keep'} in group(ec2,identity)['Tags']
    ingress=next(r for r in rules(ec2,identity) if not r['IsEgress'])
    ec2.revoke_security_group_ingress(GroupId=identity,SecurityGroupRuleIds=[ingress['SecurityGroupRuleId']])
    assert api.update_cluster_config(name='app',deletionProtection=False,clientRequestToken='repair')['update']['id']==result['update']['id']
    assert len(rules(ec2,identity))==1
    process.kill();process.wait(timeout=15);start(emulator)
    assert api.describe_cluster(name='app')['cluster']['resourcesVpcConfig']['clusterSecurityGroupId']==identity
    assert len(rules(ec2,identity))==1  # Restarts preserve intentional changes; updates repair them.
    api.update_cluster_config(name='app',deletionProtection=False)
    defaults(ec2,api.describe_cluster(name='app')['cluster'],internet=False)
    defaults(ec2,api.describe_cluster(name='second')['cluster'])


def test_native_workers_and_dependency_safe_cleanup(runtime,emulator,tmp_path):
    process,endpoint,database,_=runtime
    api,admin,server,request=setup(endpoint,tmp_path)
    ec2=client(endpoint,'ec2');cluster=api.describe_cluster(name='app')['cluster'];identity=defaults(ec2,cluster)
    api.create_nodegroup(**request);group_wait(api)
    node=nodes(admin,server,'workers')[0];iid=node['spec']['providerID'].rsplit('/',1)[-1]
    instance=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert [g['GroupId'] for g in instance['SecurityGroups']]==[identity]
    eni=ec2.describe_network_interfaces(NetworkInterfaceIds=[instance['NetworkInterfaces'][0]['NetworkInterfaceId']])['NetworkInterfaces'][0]
    assert [g['GroupId'] for g in eni['Groups']]==[identity]
    asg=api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['resources']['autoScalingGroups'][0]['name']
    template=client(endpoint,'autoscaling').describe_auto_scaling_groups(AutoScalingGroupNames=[asg])['AutoScalingGroups'][0]['LaunchTemplate']['LaunchTemplateId']
    assert ec2.describe_launch_template_versions(LaunchTemplateId=template,Versions=['1'])['LaunchTemplateVersions'][0]['LaunchTemplateData']['SecurityGroupIds']==[identity]
    pod(admin,server,'app','workers','echo security-group-worker; sleep 86400');original=pod_wait(admin,server,'app')
    omitted=os.environ.get('AWS_MOCK_EKS_OMITTED_BINARY')
    if omitted:
        process.kill();process.wait(timeout=15);process,_,_=emulator(executable=omitted)
        rejects(ec2.delete_security_group,'DependencyViolation',GroupId=identity)
        assert group(ec2,identity)['GroupId']==identity
        process.kill();process.wait(timeout=15);process,_,_=start(emulator)
        assert eventually(lambda:pod_wait(admin,server,'app'))['metadata']['uid']==original['metadata']['uid']
    process.kill();process.wait(timeout=15);start(emulator)
    assert eventually(lambda:pod_wait(admin,server,'app'))['metadata']['uid']==original['metadata']['uid']
    assert api.describe_cluster(name='app')['cluster']['resourcesVpcConfig']['clusterSecurityGroupId']==identity
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    # A caller's interface keeps deletion pending until the caller detaches the group.
    external=ec2.create_network_interface(SubnetId=request['subnets'][0],Groups=[identity])['NetworkInterface']['NetworkInterfaceId']
    with sqlite3.connect(database) as db:
        owner=db.execute("SELECT json_extract(internal,'$.id') FROM eks_clusters WHERE name='app'").fetchone()[0]
        db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.eksCluster','foreign') WHERE id=?",[identity])
    api.delete_cluster(name='app')
    eventually(lambda:any('ownership mismatch' in x['message'] for x in api.describe_cluster(name='app')['cluster']['health']['issues']))
    defaults(ec2,cluster)
    with sqlite3.connect(database) as db:db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.eksCluster',?) WHERE id=?",[owner,identity])
    eventually(lambda:any('network interface' in x['message'] for x in api.describe_cluster(name='app')['cluster']['health']['issues']))
    issue=api.describe_cluster(name='app')['cluster']['health']['issues'][0]
    assert issue['code']=='ConfigurationConflict' and issue['resourceIds']==[identity]
    defaults(ec2,cluster)
    assert ec2.describe_network_interfaces(NetworkInterfaceIds=[external])['NetworkInterfaces']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_delete BEFORE DELETE ON ec2_resources WHEN OLD.kind='security-group' BEGIN SELECT RAISE(FAIL,'injected group deletion failure'); END")
    ec2.delete_network_interface(NetworkInterfaceId=external)
    eventually(lambda:any(x['code']=='InternalFailure' and x['resourceIds']==[identity] and x['message']=='Database operation failed' for x in api.describe_cluster(name='app')['cluster']['health']['issues']) and 'injected group deletion failure' in (tmp_path/'server.log').read_text())
    defaults(ec2,cluster)
    # A checkpoint failure after group deletion must roll its rules back as well.
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_group_delete')
        db.execute("CREATE TRIGGER fail_cluster_delete BEFORE DELETE ON eks_clusters BEGIN SELECT RAISE(FAIL,'injected cluster deletion failure'); END")
    eventually(lambda:'injected cluster deletion failure' in (tmp_path/'server.log').read_text())
    defaults(ec2,cluster)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_cluster_delete')
    wait(api,'DELETED')
    rejects(ec2.describe_security_groups,'InvalidGroup.NotFound',GroupIds=[identity])
    assert rules(ec2,identity)==[]


def test_upgrade_attaches_group_without_replacing_native_workers(runtime,emulator,tmp_path):
    old=os.environ.get('AWS_MOCK_EKS_PRE_SECURITY_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_EKS_PRE_SECURITY_BINARY to the preceding build')
    process,endpoint,database,_=runtime
    current_binary=process.args[0]
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=old)
    api,admin,server,request=setup(endpoint,tmp_path);api.create_nodegroup(**request);group_wait(api)
    before=api.describe_cluster(name='app')['cluster'];assert 'clusterSecurityGroupId' not in before['resourcesVpcConfig']
    original_node=nodes(admin,server,'workers')[0]
    pod(admin,server,'app','workers','echo upgrading; sleep 86400');original_pod=pod_wait(admin,server,'app')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_migration BEFORE INSERT ON ec2_resources WHEN NEW.kind='security-group-rule' BEGIN SELECT RAISE(FAIL,'injected group migration failure'); END")
    failed=subprocess.run([current_binary,'--bind','127.0.0.1:0','--data',str(database)],capture_output=True,text=True,timeout=30)
    assert failed.returncode!=0 and 'injected group migration failure' in failed.stdout+failed.stderr
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT json_extract(document,'$.resourcesVpcConfig.clusterSecurityGroupId') FROM eks_clusters").fetchone()[0] is None
        assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='security-group' AND json_extract(attributes,'$.eksCluster') IS NOT NULL").fetchone()[0]==0
        db.execute('DROP TRIGGER fail_group_migration')
    start(emulator)
    current=api.describe_cluster(name='app')['cluster'];ec2=client(endpoint,'ec2');identity=defaults(ec2,current)
    assert current['arn']==before['arn'] and current['endpoint']==before['endpoint']
    assert eventually(lambda:pod_wait(admin,server,'app'))['metadata']['uid']==original_pod['metadata']['uid']
    assert nodes(admin,server,'workers')[0]['metadata']['uid']==original_node['metadata']['uid']
    iid=original_node['spec']['providerID'].rsplit('/',1)[-1]
    instance=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert [g['GroupId'] for g in instance['SecurityGroups']]==[identity]
    assert [g['GroupId'] for g in instance['NetworkInterfaces'][0]['Groups']]==[identity]
    eni=ec2.describe_network_interfaces(NetworkInterfaceIds=[instance['NetworkInterfaces'][0]['NetworkInterfaceId']])['NetworkInterfaces'][0]
    assert [g['GroupId'] for g in eni['Groups']]==[identity]
    asg=api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['resources']['autoScalingGroups'][0]['name']
    template=client(endpoint,'autoscaling').describe_auto_scaling_groups(AutoScalingGroupNames=[asg])['AutoScalingGroups'][0]['LaunchTemplate']['LaunchTemplateId']
    assert ec2.describe_launch_template_versions(LaunchTemplateId=template,Versions=['1'])['LaunchTemplateVersions'][0]['LaunchTemplateData']['SecurityGroupIds']==[identity]
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    api.delete_cluster(name='app');wait(api,'DELETED')


def test_cluster_cleanup_preserves_groups_used_by_another_cluster(emulator):
    # Exercise catalog cleanup without starting Kubernetes containers.
    _,endpoint,_=start(emulator,'--docker','/usr/bin/true')
    api=client(endpoint);ec2=client(endpoint,'ec2');request=network(endpoint)
    cluster=api.create_cluster(**request)['cluster'];identity=defaults(ec2,cluster)
    api.create_cluster(**dict(request,name='dependent',resourcesVpcConfig=dict(request['resourcesVpcConfig'],securityGroupIds=[identity])))
    api.delete_cluster(name='app')
    eventually(lambda:any(x['code']=='ConfigurationConflict' and x['resourceIds']==[identity] for x in api.describe_cluster(name='app')['cluster']['health']['issues']))
    defaults(ec2,cluster)
    api.delete_cluster(name='dependent');wait(api,'DELETED',name='dependent')
    wait(api,'DELETED')
    rejects(ec2.describe_security_groups,'InvalidGroup.NotFound',GroupIds=[identity])
    assert rules(ec2,identity)==[]


def test_cluster_cleanup_preserves_vpc_link_and_omitted_service(emulator):
    process,endpoint,_=start(emulator,'--docker','/usr/bin/true')
    api=client(endpoint);ec2=client(endpoint,'ec2');gateway=client(endpoint,'apigatewayv2');request=network(endpoint)
    cluster=api.create_cluster(**request)['cluster'];identity=defaults(ec2,cluster)
    link=gateway.create_vpc_link(Name='dependent',SubnetIds=request['resourcesVpcConfig']['subnetIds'],SecurityGroupIds=[identity])['VpcLinkId']
    def pending():
        return any(x['code']=='ConfigurationConflict' and x['resourceIds']==[identity] and 'VPC link' in x['message'] for x in api.describe_cluster(name='app')['cluster']['health']['issues'])
    reduced=os.environ.get('AWS_MOCK_EKS_REDUCED_BINARY')
    if reduced:
        process.kill();process.wait(timeout=15);process,_,_=emulator(executable=reduced)
    api.delete_cluster(name='app')
    eventually(pending)
    defaults(ec2,cluster)
    process.kill();process.wait(timeout=15);start(emulator)
    eventually(pending)
    assert gateway.get_vpc_link(VpcLinkId=link)['SecurityGroupIds']==[identity]
    gateway.delete_vpc_link(VpcLinkId=link)
    wait(api,'DELETED')
    rejects(ec2.describe_security_groups,'InvalidGroup.NotFound',GroupIds=[identity])
    assert rules(ec2,identity)==[]
