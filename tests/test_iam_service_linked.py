import json
import os
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

SERVICES=[('autoscaling','AWSServiceRoleForAutoScaling','AutoScalingServiceRolePolicy'),
    ('ecs','AWSServiceRoleForECS','AmazonECSServiceRolePolicy'),
    ('elasticloadbalancing','AWSServiceRoleForElasticLoadBalancing','AWSElasticLoadBalancingServiceRolePolicy'),
    ('rds','AWSServiceRoleForRDS','AmazonRDSServiceRolePolicy'),
    ('kafka','AWSServiceRoleForKafka','KafkaServiceRolePolicy'),
    ('elasticache','AWSServiceRoleForElastiCache','ElastiCacheServiceRolePolicy')]


def client(endpoint,service='iam',account='000000000000',region='us-east-1'):
    return boto3.client(service,endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))


def error(code,method,**args):
    with pytest.raises(ClientError) as caught:method(**args)
    assert caught.value.response['Error']['Code']==code,caught.value


def delete(api,name):
    task=api.delete_service_linked_role(RoleName=name)['DeletionTaskId']
    return task,status(api,task)


def status(api,task):
    result=api.get_service_linked_role_deletion_status(DeletionTaskId=task)
    result.pop('ResponseMetadata')
    return result


def test_roles_policies_guards_descriptions_and_deletion(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    api=client(endpoint)
    for service,name,policy in SERVICES:
        role=api.create_service_linked_role(AWSServiceName=service+'.amazonaws.com',Description='local service')['Role']
        assert role['RoleName']==name and role['Path']=='/aws-service-role/'+service+'.amazonaws.com/'
        assert role['Arn']=='arn:aws:iam::000000000000:role'+role['Path']+name
        assert role['AssumeRolePolicyDocument']['Statement']==[{'Effect':'Allow','Principal':{'Service':service+'.amazonaws.com'},'Action':'sts:AssumeRole'}]
        assert 'ServiceLinkedRole' not in role
        policy_arn='arn:aws:iam::aws:policy/aws-service-role/'+policy
        assert api.list_attached_role_policies(RoleName=name)['AttachedPolicies']==[{'PolicyName':policy,'PolicyArn':policy_arn}]
        assert api.get_policy(PolicyArn=policy_arn)['Policy']['AttachmentCount']==1
        for method,args in [
            (api.delete_role,{}),(api.update_assume_role_policy,{'PolicyDocument':json.dumps(role['AssumeRolePolicyDocument'])}),
            (api.put_role_policy,{'PolicyName':'changed','PolicyDocument':'{}'}),
            (api.delete_role_policy,{'PolicyName':'changed'}),
            (api.attach_role_policy,{'PolicyArn':'arn:aws:iam::aws:policy/ReadOnlyAccess'}),
            (api.detach_role_policy,{'PolicyArn':policy_arn}),
            (api.put_role_permissions_boundary,{'PermissionsBoundary':'arn:aws:iam::aws:policy/ReadOnlyAccess'}),
            (api.delete_role_permissions_boundary,{}),(api.update_role,{'MaxSessionDuration':7200}),
            (api.add_role_to_instance_profile,{'InstanceProfileName':'missing'})]:
            error('UnmodifiableEntity',method,RoleName=name,**args)
        api.update_role_description(RoleName=name,Description='updated')
        api.update_role(RoleName=name,Description='updated again')
        assert api.get_role(RoleName=name)['Role']['Description']=='updated again'
        error('InvalidInput',api.create_service_linked_role,AWSServiceName=service+'.amazonaws.com')
        _,result=delete(api,name);assert result['Status']=='SUCCEEDED'
        error('NoSuchEntity',api.get_role,RoleName=name)
        assert api.get_policy(PolicyArn=policy_arn)['Policy']['AttachmentCount']==0


def test_suffix_validation_forged_path_and_isolation(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    api=client(endpoint)
    for args in [{'AWSServiceName':'unsupported.amazonaws.com'}, {'AWSServiceName':'ecs.amazonaws.com','CustomSuffix':'app'}, {'AWSServiceName':'autoscaling.amazonaws.com','CustomSuffix':'bad/suffix'}]:
        error('InvalidInput',api.create_service_linked_role,**args)
    assert api.list_roles()['Roles']==[]
    role=api.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com',CustomSuffix='local')['Role']
    assert role['RoleName']=='AWSServiceRoleForAutoScaling_local'
    other=client(endpoint,account='111111111111')
    assert other.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com',CustomSuffix='local')['Role']['RoleName']==role['RoleName']
    task=api.delete_service_linked_role(RoleName=role['RoleName'])['DeletionTaskId']
    error('NoSuchEntity',other.get_service_linked_role_deletion_status,DeletionTaskId=task)
    assert api.get_service_linked_role_deletion_status(DeletionTaskId=task)['Status']=='SUCCEEDED'
    trust=json.dumps(role['AssumeRolePolicyDocument'])
    api.create_role(RoleName=role['RoleName'],Path=role['Path'],AssumeRolePolicyDocument=trust)
    error('NoSuchEntity',api.delete_service_linked_role,RoleName=role['RoleName'])
    api.delete_role(RoleName=role['RoleName'])
    delete(other,role['RoleName'])


def test_deletion_survives_restart_and_failed_commit(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    api=client(endpoint)
    role=api.create_service_linked_role(AWSServiceName='ecs.amazonaws.com')['Role']
    task=api.delete_service_linked_role(RoleName=role['RoleName'])['DeletionTaskId']
    assert api.delete_service_linked_role(RoleName=role['RoleName'])['DeletionTaskId']==task
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_role_deletion BEFORE UPDATE OF document ON iam_resources WHEN NEW.kind='ServiceLinkedRoleDeletion' AND json_extract(NEW.document,'$.Status')='SUCCEEDED' BEGIN SELECT RAISE(FAIL,'injected role deletion failure'); END")
    emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    error('InternalError',api.get_service_linked_role_deletion_status,DeletionTaskId=task)
    assert api.get_role(RoleName=role['RoleName'])['Role']['RoleId']==role['RoleId']
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute("SELECT document FROM iam_resources WHERE kind='ServiceLinkedRoleDeletion'").fetchone()[0])['Status']=='IN_PROGRESS'
        db.execute('DROP TRIGGER fail_role_deletion')
    assert api.get_service_linked_role_deletion_status(DeletionTaskId=task)['Status']=='SUCCEEDED'
    replacement=api.create_service_linked_role(AWSServiceName='ecs.amazonaws.com')['Role']
    assert replacement['RoleId']!=role['RoleId']
    assert api.get_service_linked_role_deletion_status(DeletionTaskId=task)['Status']=='SUCCEEDED'
    assert api.get_role(RoleName=role['RoleName'])['Role']['RoleId']==replacement['RoleId']
    delete(api,role['RoleName'])


def test_dependencies_across_regions_survive_ecs_module_removal(emulator):
    process,endpoint,_=emulator()
    api=client(endpoint)
    role=api.create_service_linked_role(AWSServiceName='ecs.amazonaws.com')['Role']
    pending=api.delete_service_linked_role(RoleName=role['RoleName'])['DeletionTaskId']
    clusters=[]
    for region in ['us-east-1','eu-west-1']:
        ecs=client(endpoint,'ecs',region=region)
        clusters.append((region,ecs.create_cluster(clusterName='app')['cluster']['clusterArn']))
    other=client(endpoint,'ecs',account='111111111111')
    other.create_cluster(clusterName='other')
    china=client(endpoint,'ecs',region='cn-north-1')
    china_arn=china.create_cluster(clusterName='china')['cluster']['clusterArn']
    task,result=delete(api,role['RoleName'])
    assert task==pending and result['Status']=='FAILED'
    assert result['Reason']['RoleUsageList']==[{'Region':region,'Resources':[arn]} for region,arn in sorted(clusters)]
    if os.environ.get('AWS_MOCK_IAM_BINARY'):
        emulator.stop();emulator(executable=os.environ['AWS_MOCK_IAM_BINARY'])
        _,reduced=delete(api,role['RoleName'])
        assert reduced==result
        emulator.stop();emulator()
    for region,_ in clusters:client(endpoint,'ecs',region=region).delete_cluster(cluster='app')
    assert status(api,task)==result
    _,result=delete(api,role['RoleName']);assert result['Status']=='SUCCEEDED'
    other.delete_cluster(cluster='other')
    china_iam=client(endpoint,region='cn-north-1')
    china_role=china_iam.get_role(RoleName='AWSServiceRoleForECS')['Role']
    assert china_role['Arn'].startswith('arn:aws-cn:iam::')
    _,result=delete(china_iam,china_role['RoleName'])
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'cn-north-1','Resources':[china_arn]}]
    china.delete_cluster(cluster='china')
    _,result=delete(china_iam,china_role['RoleName']);assert result['Status']=='SUCCEEDED'


def test_autoscaling_custom_role_dependencies_are_specific(emulator):
    from test_autoscaling import network,wait_for
    _,endpoint,_=emulator()
    api=client(endpoint);ec2=client(endpoint,'ec2');asg=client(endpoint,'autoscaling')
    default=api.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com')['Role']
    custom=api.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com',CustomSuffix='app')['Role']
    vpc,subnet,template=network(ec2)
    try:
        asg.create_auto_scaling_group(AutoScalingGroupName='app',MinSize=0,MaxSize=0,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template},ServiceLinkedRoleARN=custom['Arn'])
        _,result=delete(api,default['RoleName']);assert result['Status']=='SUCCEEDED'
        _,result=delete(api,custom['RoleName']);assert result['Status']=='FAILED'
        arn=asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['AutoScalingGroupARN']
        assert result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[arn]}]
        asg.delete_auto_scaling_group(AutoScalingGroupName='app',ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        _,result=delete(api,custom['RoleName']);assert result['Status']=='SUCCEEDED'
    finally:
        for group in asg.describe_auto_scaling_groups()['AutoScalingGroups']:asg.delete_auto_scaling_group(AutoScalingGroupName=group['AutoScalingGroupName'],ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL, Redis and Redpanda runtimes')
@pytest.mark.parametrize('automatic',[False,True])
def test_native_database_cache_broker_and_load_balancer_dependencies(emulator,automatic):
    from pathlib import Path
    import time
    from test_elbv2 import network
    from test_rds_instances import create as create_db
    from test_elasticache import create as create_cache
    postgres=Path('.tools/postgres/bin').resolve();redis=Path('.tools/redis/bin/redis-server').resolve()
    _,endpoint,state=emulator('--postgres-bin',str(postgres),'--redis-server',str(redis))
    iam=client(endpoint);ec2=client(endpoint,'ec2');elb=client(endpoint,'elbv2');kafka=client(endpoint,'kafka')
    rds=client(endpoint,'rds');cache=client(endpoint,'elasticache')
    roles={service:name for service,name,_ in SERVICES if service in ['rds','elasticache','kafka','elasticloadbalancing']}
    if not automatic:
        for service,name in roles.items():assert iam.create_service_linked_role(AWSServiceName=service+'.amazonaws.com')['Role']['RoleName']==name
    vpc,subnets=network(ec2)
    broker=None;balancer=None;db=False;cached=False
    def broker_deleted():
        if not broker:return
        deadline=time.monotonic()+45
        while time.monotonic()<deadline:
            try:kafka.describe_cluster(ClusterArn=broker)
            except ClientError as exc:
                assert exc.response['Error']['Code']=='NotFoundException';return
            time.sleep(.1)
        raise AssertionError('Broker deletion did not finish')
    try:
        if automatic:
            from test_iam import TRUST
            iam.create_role(RoleName=roles['rds'],Path='/aws-service-role/rds.amazonaws.com/',AssumeRolePolicyDocument=json.dumps(TRUST))
            error('InvalidInput',create_db,api=rds)
            assert rds.describe_db_instances()['DBInstances']==[]
            assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
            assert not list(state.with_suffix('.rds').glob('*/pgdata'))
            iam.delete_role(RoleName=roles['rds'])
        database=create_db(rds);db=True
        cluster=create_cache(cache);cached=True
        balancer=elb.create_load_balancer(Name='app',Subnets=subnets,Scheme='internal')['LoadBalancers'][0]['LoadBalancerArn']
        broker=kafka.create_cluster(ClusterName='app',KafkaVersion='3.9.x',NumberOfBrokerNodes=2,
            BrokerNodeGroupInfo={'ClientSubnets':subnets,'InstanceType':'kafka.t3.small','StorageInfo':{'EbsStorageInfo':{'VolumeSize':10}}},
            ClientAuthentication={'Unauthenticated':{'Enabled':True}},
            EncryptionInfo={'EncryptionInTransit':{'ClientBroker':'PLAINTEXT','InCluster':True}})['ClusterArn']
        assert {v['RoleName'] for v in iam.list_roles()['Roles']}==set(roles.values())
        for service,arn in [('rds',database['DBInstanceArn']),('elasticache',cluster['ARN']),('kafka',broker),('elasticloadbalancing',balancer)]:
            _,result=delete(iam,roles[service])
            assert result['Status']=='FAILED'
            assert result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[arn]}]
        rds.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True);db=False
        cache.delete_cache_cluster(CacheClusterId='cache');cached=False
        elb.delete_load_balancer(LoadBalancerArn=balancer);balancer=None
        kafka.delete_cluster(ClusterArn=broker);broker_deleted();broker=None
        for role in roles.values():
            _,result=delete(iam,role);assert result['Status']=='SUCCEEDED'
    finally:
        if db:rds.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
        if cached:cache.delete_cache_cluster(CacheClusterId='cache')
        if balancer:elb.delete_load_balancer(LoadBalancerArn=balancer)
        if broker:kafka.delete_cluster(ClusterArn=broker);broker_deleted()
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
