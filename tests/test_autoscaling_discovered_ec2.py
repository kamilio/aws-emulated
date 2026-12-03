"""Auto Scaling owns durable jobs while independent EC2 owns real guest instances."""
import base64
import json
import os
import sqlite3
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling import network, wait_for
from test_discovered_logs import services, until
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_sns import client
from test_service_discovery import publish


@pytest.fixture
def independent(services,emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY to cli,autoscaling')
    ep,ee,ed=services('ec2')
    args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=binary)
    services.endpoints['autoscaling']=endpoint;publish(tmp_path,services.endpoints)
    return SimpleNamespace(process=process,endpoint=endpoint,database=database,ep=ep,ee=ee,ed=ed,args=args,binary=binary,root=tmp_path)


def group(api,name='workers'):
    return api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]


def create(s,*,desired=0,name='workers',account='000000000000',region='us-east-1'):
    api=client(s.endpoint,'autoscaling',account=account,region=region)
    ec2=ec2_client(s.ee) if hasattr(s,'vmargs') else client(s.ee,'ec2',account=account,region=region)
    vpc,subnet,template=network(ec2)
    args=dict(AutoScalingGroupName=name,MinSize=0,MaxSize=3,DesiredCapacity=desired,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template,'Version':'$Latest'},Tags=[{'Key':'Environment','Value':'independent','PropagateAtLaunch':True}])
    api.create_auto_scaling_group(**args)
    return api,ec2,vpc,subnet,template,args


def test_configuration_validation_scope_restarts_and_full_upgrade(independent,services,emulator):
    s=independent
    api,ec2,vpc,subnet,template,args=create(s)
    assert group(api)['LaunchTemplate']=={'LaunchTemplateId':template,'LaunchTemplateName':'autoscaling-template','Version':'$Latest'}
    assert group(api)['AvailabilityZones']==['us-east-1a']
    before=group(api)
    for change in [dict(VPCZoneIdentifier='subnet-missing'),dict(LaunchTemplate={'LaunchTemplateId':template,'Version':'999'}),dict(MinSize=4,MaxSize=2)]:
        with pytest.raises(ClientError):api.update_auto_scaling_group(AutoScalingGroupName='workers',**change)
        assert group(api)==before
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        other=client(s.endpoint,'autoscaling',account=account,region=region)
        assert other.describe_auto_scaling_groups()['AutoScalingGroups']==[]
        with pytest.raises(ClientError):other.create_auto_scaling_group(**args)
    api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultInstanceWarmup=20)
    rid=api.start_instance_refresh(AutoScalingGroupName='workers',Preferences={'InstanceWarmup':0})['InstanceRefreshId']
    wait_for(lambda:api.describe_instance_refreshes(AutoScalingGroupName='workers')['InstanceRefreshes'][0],lambda r:r['Status']=='Successful')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.ep.kill();s.ep.wait(timeout=15);services('ec2')
    assert group(api)['DefaultInstanceWarmup']==20
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
    if full:=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY'):
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
        assert client(s.endpoint,'ec2').describe_launch_templates()['LaunchTemplates']==[]
        api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=7)
        assert group(api)['DefaultCooldown']==7
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_empty_group_can_be_deleted_during_ec2_outage(independent):
    s=independent
    api,ec2,*_=create(s)
    s.ep.kill();s.ep.wait(timeout=15)
    assert group(api)['DesiredCapacity']==0
    with pytest.raises(ClientError):api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=10)
    assert group(api)['DefaultCooldown']==300
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)


@contextmanager
def proxy(services,path,action,*,lose=False):
    accepted,release=threading.Event(),threading.Event()
    calls=[];destination=services.endpoints['ec2']
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=30)
            if self.headers.get('x-amz-target','').endswith(action):
                calls.append(json.loads(data));accepted.set();release.wait(12)
                if lose:self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
            self.end_headers();self.wfile.write(response.content)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(path,dict(services.endpoints,ec2=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(path,services.endpoints)


def test_remote_preflight_does_not_overwrite_concurrent_group_changes(independent,services):
    s=independent
    api,ec2,*_=create(s)
    # Keep the runtime from also requesting a catalog during this specific race.
    with sqlite3.connect(s.database) as db:db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.nextAttempt',9999999999)")
    with proxy(services,s.root,'DescribeAutoScalingResources') as (accepted,release,_),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.update_auto_scaling_group,AutoScalingGroupName='workers',DefaultCooldown=17)
        assert accepted.wait(4)
        assert group(api)['DefaultCooldown']==300
        api.create_or_update_tags(Tags=[{'ResourceId':'workers','ResourceType':'auto-scaling-group','Key':'Concurrent','Value':'kept','PropagateAtLaunch':True}])
        release.set()
        with pytest.raises(ClientError,match='ResourceContention') as failure:pending.result(timeout=10)
        assert failure.value.response['ResponseMetadata']['HTTPStatusCode']==500
    assert group(api)['DefaultCooldown']==300
    assert any(tag['Key']=='Concurrent' for tag in group(api)['Tags'])


def native(s,services,vm_tools):
    qemu,img,image=vm_tools
    s.ep.kill();s.ep.wait(timeout=15)
    s.vmargs=('--qemu',qemu,'--qemu-img',img,'--ec2-image',f'{AMI}={image}')
    s.ep,_,_=services('ec2',*s.vmargs)


def members(api,n):
    return wait_for(lambda:group(api)['Instances'],lambda rows:len(rows)==n and all(i['LifecycleState']=='InService' for i in rows),timeout=120)


def instances(ec2):
    return [i for r in ec2.describe_instances()['Reservations'] for i in r['Instances'] if i['State']['Name']!='terminated']



def guest_application(ec2,vpc,subnet,template):
    ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':True})
    security=ec2.create_security_group(GroupName='application',Description='Guest HTTP',VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    def version(greeting):
        data=Path('tests/terraform/autoscaling/user-data.sh').read_text().replace('Terraform launched a real Linux application',greeting)
        return str(ec2.create_launch_template_version(LaunchTemplateId=template,SourceVersion='1',LaunchTemplateData={'UserData':base64.b64encode(data.encode()).decode(),'SecurityGroupIds':[security]})['LaunchTemplateVersion']['VersionNumber'])
    def application(iid):
        info=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return wait_application(info['PublicIpAddress'],ec2,iid).strip()
    return version,application


def test_real_vm_health_replacement_capacity_restarts_and_force_delete(independent,services,emulator,vm_tools):
    s=independent;native(s,services,vm_tools)
    api,ec2,vpc,subnet,template,_=create(s)
    version,application=guest_application(ec2,vpc,subnet,template)
    version('original')
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1)
    iid=members(api,1)[0]['InstanceId']
    assert application(iid)=='original'
    assert len(instances(ec2))==1
    assert any(t=={'Key':'aws:autoscaling:groupName','Value':'workers'} for t in instances(ec2)[0]['Tags'])
    api.set_instance_protection(AutoScalingGroupName='workers',InstanceIds=[iid],ProtectedFromScaleIn=True)
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=2)
    assert iid in [i['InstanceId'] for i in members(api,2)]
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.ep.kill();s.ep.wait(timeout=15);s.ep,_,_=services('ec2',*s.vmargs)
    assert len(members(api,2))==2
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1)
    assert members(api,1)[0]['InstanceId']==iid
    assert application(iid)=='original'
    ec2.stop_instances(InstanceIds=[iid])
    replacement=wait_for(lambda:group(api)['Instances'],lambda rows:len(rows)==1 and rows[0]['InstanceId']!=iid and rows[0]['LifecycleState']=='InService',timeout=120)[0]['InstanceId']
    assert application(replacement)=='original'
    ec2.modify_instance_attribute(InstanceId=replacement,DisableApiTermination={'Value':True})
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
    assert instances(ec2)==[] and ec2.describe_volumes()['Volumes']==[]


@pytest.mark.parametrize('crash',[False,True])
def test_lost_native_launch_reply_reuses_persisted_job(independent,services,emulator,vm_tools,crash):
    s=independent;native(s,services,vm_tools)
    api,ec2,_,_,template,_=create(s)
    with proxy(services,s.root,'ExecuteAutoScalingInstance',lose=True) as (accepted,release,calls):
        api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1)
        assert accepted.wait(20)
        launched=instances(ec2);assert len(launched)==1
        iid=launched[0]['InstanceId']
        if crash:
            s.process.kill();s.process.wait(timeout=15)
            # An accepted launch must be recoverable even after its source template
            # disappears; EC2's persisted client token identifies the existing guest.
            ec2.delete_launch_template(LaunchTemplateId=template)
            emulator(*s.args,executable=s.binary)
        release.set()
    assert members(api,1)[0]['InstanceId']==iid
    assert len(instances(ec2))==1
    assert len({call['task']['request']['ClientToken'] for call in calls})==1
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
    assert instances(ec2)==[]


def test_remote_scope_cannot_terminate_another_groups_instance(independent,services,vm_tools):
    s=independent;native(s,services,vm_tools)
    api,ec2,*_=create(s,desired=1)
    iid=members(api,1)[0]['InstanceId']
    payload={'owner':group(api)['AutoScalingGroupARN'].replace('/workers','/foreign'),'name':'foreign','task':{'kind':'terminate','instance':iid,'request':{'InstanceId.1':iid}}}
    response=requests.post(s.ee,json=payload,headers={'x-amz-target':'AwsEmulatedEc2.ExecuteAutoScalingInstance'},timeout=5)
    assert response.status_code==400 and 'another Auto Scaling group' in response.text
    assert instances(ec2)[0]['State']['Name']=='running'
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)


@pytest.mark.parametrize('failure',['ownership','acknowledgement','deletion'])
def test_native_launch_write_failure_restarts_and_full_upgrade_preserve_one_guest(independent,services,emulator,vm_tools,failure):
    s=independent;native(s,services,vm_tools)
    api,ec2,*_=create(s)
    database=s.ed if failure=='ownership' else s.database
    statement=("CREATE TRIGGER reject_launch BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.attributes,'$.autoScalingOwner') IS NOT NULL BEGIN SELECT RAISE(FAIL,'ownership write failed'); END"
               if failure=='ownership' else
               "CREATE TRIGGER reject_launch BEFORE UPDATE ON autoscaling_groups WHEN json_array_length(NEW.document,'$.Instances')>0 BEGIN SELECT RAISE(FAIL,'acknowledgement write failed'); END")
    with sqlite3.connect(database) as db:db.execute(statement)
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1)
    if failure=='ownership':
        wait_for(lambda:s.ed.with_name('server.log').read_text(),lambda text:'ownership write failed' in text)
        activity=wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName='workers')['Activities'],lambda rows:rows and rows[0].get('StatusMessage','').startswith('EC2 operation will retry'))[0]
        assert activity['StatusCode']=='InProgress'
    else:
        wait_for(lambda:s.database.with_name('server.log').read_text(),lambda text:'acknowledgement write failed' in text)
    launched=instances(ec2);assert len(launched)==1
    iid=launched[0]['InstanceId']
    assert group(api)['Instances']==[]
    with sqlite3.connect(s.database) as db:
        task=json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])['task']
    with sqlite3.connect(s.ed) as db:
        attrs=json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",(iid,)).fetchone()[0])
        assert (attrs.get('autoScalingOwner') is not None)==(failure!='ownership')
    if failure=='deletion':
        api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
        assert group(api)['Status']=='Delete in progress'
    s.process.kill();s.process.wait(timeout=15)
    s.ep.kill();s.ep.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_launch')
    s.ep,_,_=services('ec2',*s.vmargs)
    full=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY',s.binary)
    s.process,_,_=emulator(*s.args,executable=full)
    if failure=='deletion':
        wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        activities=api.describe_scaling_activities(AutoScalingGroupName='workers',IncludeDeletedGroups=True)['Activities']
        assert len(activities)==2 and all(a['StatusCode']=='Successful' for a in activities)
        assert task['id'] in {a['ActivityId'] for a in activities}
        assert instances(ec2)==[] and ec2.describe_volumes()['Volumes']==[]
        return
    assert members(api,1)[0]['InstanceId']==iid
    assert len(instances(ec2))==1
    activities=api.describe_scaling_activities(AutoScalingGroupName='workers')['Activities']
    assert len(activities)==1 and activities[0]['ActivityId']==task['id'] and activities[0]['StatusCode']=='Successful'
    assert not activities[0].get('StatusMessage')
    with sqlite3.connect(s.ed) as db:
        attrs=json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",(iid,)).fetchone()[0])
        assert attrs['autoScalingOwner']==group(api)['AutoScalingGroupARN']
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
    assert instances(ec2)==[] and ec2.describe_volumes()['Volumes']==[]


def test_saved_local_catalog_is_not_rebound_when_ec2_module_is_removed(independent,emulator):
    s=independent
    full=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_AUTOSCALING_FULL_BINARY')
    s.process.kill();s.process.wait(timeout=15)
    s.process,_,_=emulator(*s.args,executable=full)
    api=client(s.endpoint,'autoscaling');ec2=client(s.endpoint,'ec2')
    vpc,subnet,template=network(ec2)
    api.create_auto_scaling_group(AutoScalingGroupName='workers',MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template})
    before=group(api)
    s.process.kill();s.process.wait(timeout=15)
    s.process,_,_=emulator(*s.args,executable=s.binary)
    assert group(api)==before
    with pytest.raises(ClientError,match='Restore EC2'):
        api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=8)
    assert group(api)==before
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1)
    with sqlite3.connect(s.database) as db:
        assert json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0]).get('ec2Owner') is None
    assert client(s.ee,'ec2').describe_launch_templates()['LaunchTemplates']==[]
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=0)
    s.process.kill();s.process.wait(timeout=15)
    s.process,_,_=emulator(*s.args,executable=full)
    api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=8)
    assert group(api)['DefaultCooldown']==8
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_deleted_subnet_reports_failure_without_stalling_other_remote_groups(independent):
    s=independent
    api,ec2,vpc,subnet,template,args=create(s,name='a-deleted-subnet')
    other=ec2.create_subnet(VpcId=vpc,CidrBlock='10.89.1.0/24')['Subnet']['SubnetId']
    api.create_auto_scaling_group(**dict(args,AutoScalingGroupName='b-working-subnet',VPCZoneIdentifier=other))
    ec2.delete_subnet(SubnetId=subnet)
    for name in ['a-deleted-subnet','b-working-subnet']:
        api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=1)
    for name,message in [('a-deleted-subnet','subnet'),('b-working-subnet','AMI')]:
        rows=wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName=name)['Activities'],lambda rows:rows and rows[0]['StatusCode']=='Failed',timeout=5)
        assert message in rows[0]['StatusMessage']
        api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    assert instances(ec2)==[]


@pytest.mark.parametrize('region,partition',[('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_remote_catalog_partition_scope(independent,region,partition):
    s=independent
    api,ec2,*_=create(s,account='123456789012',region=region)
    assert group(api)['AutoScalingGroupARN'].startswith(f'arn:{partition}:autoscaling:{region}:123456789012:')
    assert client(s.endpoint,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)


def test_launcher_runs_independent_scaling_and_ec2_without_docker(tmp_path,vm_tools):
    source=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY');destination=os.environ.get('AWS_MOCK_EC2_BINARY')
    if not source or not destination:pytest.skip('Set standalone Auto Scaling and EC2 executables')
    qemu,img,image=vm_tools
    env=dict(os.environ,AWS_MOCK_QEMU=qemu,AWS_MOCK_QEMU_IMG=img,AWS_MOCK_EC2_IMAGE=f'{AMI}={image}',AWS_MOCK_DOCKER='/does-not-exist')
    command=[source,'stack','--data-dir',str(tmp_path),'--service','autoscaling='+source,'--service','ec2='+destination]
    processes=[]
    def launch():
        with (tmp_path/'launcher.log').open('a') as output:process=subprocess.Popen(command,env=env,stdout=output,stderr=output)
        processes.append(process)
        def ready():
            assert process.poll() is None,(tmp_path/'launcher.log').read_text()
            path=tmp_path/'endpoints.json'
            if path.exists():
                value=json.loads(path.read_text())
                if value['pid']==process.pid:return value['services']
        return process,until(ready,timeout=30)
    try:
        process,endpoints=launch()
        assert set(endpoints)=={'autoscaling','ec2'}
        api,ec2,*_=create(SimpleNamespace(endpoint=endpoints['autoscaling'],ee=endpoints['ec2'],vmargs=()),desired=1)
        iid=members(api,1)[0]['InstanceId']
        process.terminate();assert process.wait(timeout=30)==0
        _,restored=launch();assert restored==endpoints
        assert members(api,1)[0]['InstanceId']==iid
        assert [i['InstanceId'] for i in instances(ec2)]==[iid]
        api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        assert instances(ec2)==[] and ec2.describe_volumes()['Volumes']==[]
    finally:
        for process in reversed(processes):
            if process.poll() is None:process.terminate();assert process.wait(timeout=30)==0
