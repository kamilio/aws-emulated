import os
import sqlite3

from test_instances import AMI, ec2_client, vm_tools
from test_ec2_acls import client
from test_ebs_attachments import network
from test_launch_templates import error


def start(emulator, vm_tools):
    qemu,qemu_img,image=vm_tools
    return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def cpu(cores, threads):
    return {'CoreCount':cores,'ThreadsPerCore':threads}


def instance(ec2, iid):
    return ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]


def test_cpu_catalog_and_invalid_launch_options_allocate_nothing(emulator,vm_tools):
    _,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    rows={r['InstanceType']:r['VCpuInfo'] for r in ec2.describe_instance_types(InstanceTypes=['t2.small','t3.2xlarge','c5.xlarge','c6i.xlarge'])['InstanceTypes']}
    assert rows['c6i.xlarge']=={'DefaultVCpus':4,'DefaultCores':2,'DefaultThreadsPerCore':2,'ValidCores':[1,2],'ValidThreadsPerCore':[1,2]}
    assert rows['c5.xlarge']['ValidCores']==[2]
    assert rows['t3.2xlarge']['ValidCores']==[2,4]
    assert rows['t2.small']['ValidThreadsPerCore']==[1]
    cases=[('c6i.xlarge',cpu(0,1),'InvalidParameterValue'),('c6i.xlarge',cpu(-1,1),'InvalidParameterValue'),
           ('c6i.xlarge',cpu(3,1),'InvalidParameterValue'),('c6i.xlarge',cpu(1,3),'InvalidParameterValue'),
           ('c6i.xlarge',{'CoreCount':1},'InvalidParameterCombination'),
           ('c6i.xlarge',{'ThreadsPerCore':1},'InvalidParameterCombination'),
           ('c5.xlarge',cpu(1,2),'InvalidParameterValue'),('t2.small',cpu(1,2),'InvalidParameterValue'),
           ('t3.2xlarge',cpu(3,1),'InvalidParameterValue'),
           ('c6i.xlarge',dict(cpu(1,1),AmdSevSnp='enabled'),'NotImplemented'),
           ('c6i.xlarge',dict(cpu(1,1),NestedVirtualization='enabled'),'NotImplemented')]
    for kind,options,code in cases:
        error(code,ec2.run_instances,ImageId=AMI,InstanceType=kind,CpuOptions=options,MinCount=1,MaxCount=1)
        error(code,ec2.create_launch_template,LaunchTemplateName='invalid-cpu',LaunchTemplateData={'ImageId':AMI,'InstanceType':kind,'CpuOptions':options})
    assert not ec2.describe_instances()['Reservations']
    assert not ec2.describe_launch_templates()['LaunchTemplates']
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']


def test_cpu_template_inheritance_validation_replay_and_restart(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    data={'ImageId':AMI,'CpuOptions':cpu(1,1)}
    request=dict(LaunchTemplateName='cpu-options',LaunchTemplateData=data,ClientToken='cpu-create')
    tid=ec2.create_launch_template(**request)['LaunchTemplate']['LaunchTemplateId']
    def versions():return ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions']
    assert versions()[0]['LaunchTemplateData']==data
    error('InvalidParameterValue',ec2.create_launch_template_version,LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'InstanceType':'c5.xlarge'})
    assert len(versions())==1
    v2=ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'InstanceType':'c6i.xlarge'})['LaunchTemplateVersion']
    assert v2['LaunchTemplateData']==dict(data,InstanceType='c6i.xlarge')
    error('InvalidParameterCombination',ec2.create_launch_template_version,LaunchTemplateId=tid,SourceVersion='2',LaunchTemplateData={'CpuOptions':{'CoreCount':2}})
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_cpu_template BEFORE UPDATE ON ec2_resources WHEN NEW.kind='launch-template' BEGIN SELECT RAISE(FAIL,'CPU template failure'); END")
    error('InternalError',ec2.create_launch_template_version,LaunchTemplateId=tid,SourceVersion='2',LaunchTemplateData={'CpuOptions':cpu(2,1)})
    assert len(versions())==2
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_cpu_template')
    process.kill();process.wait(timeout=10);start(emulator,vm_tools)
    assert versions()[1]['LaunchTemplateData']['CpuOptions']==cpu(1,1)
    assert ec2.create_launch_template(**request)['LaunchTemplate']['LaunchTemplateId']==tid


def test_stopped_cpu_update_validation_scope_atomicity_and_resize_defaults(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2)
    request=dict(ImageId=AMI,InstanceType='c6i.xlarge',CpuOptions=dict(cpu(1,1),AmdSevSnp='disabled'),MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],ClientToken='cpu-retry')
    iid=ec2.run_instances(**request)['Instances'][0]['InstanceId']
    try:
        ec2.get_waiter('instance_running').wait(InstanceIds=[iid],WaiterConfig={'Delay':1,'MaxAttempts':90})
        error('InvalidState',ec2.modify_instance_cpu_options,InstanceId=iid,**cpu(2,1))
        ec2.stop_instances(InstanceIds=[iid],Force=True)
        before=instance(ec2,iid)['CpuOptions'];assert before==dict(cpu(1,1),AmdSevSnp='disabled')
        for other in [client(endpoint,account='999999999999'),client(endpoint,region='eu-west-1')]:
            error('InvalidInstanceID.NotFound',other.modify_instance_cpu_options,InstanceId=iid,**cpu(1,1))
        for value,code in [({},'InvalidParameterValue'),({'CoreCount':2},'InvalidParameterCombination'),
                           (cpu(3,1),'InvalidParameterValue'),(cpu(2,0),'InvalidParameterValue'),
                           ({'NestedVirtualization':'enabled'},'NotImplemented')]:
            error(code,ec2.modify_instance_cpu_options,InstanceId=iid,**value)
            assert instance(ec2,iid)['CpuOptions']==before
        with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_cpu_update BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='instance' BEGIN SELECT RAISE(FAIL,'CPU update failure'); END")
        error('InternalError',ec2.modify_instance_cpu_options,InstanceId=iid,**cpu(2,1))
        assert instance(ec2,iid)['CpuOptions']==before
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_cpu_update')
        updated=ec2.modify_instance_cpu_options(InstanceId=iid,**cpu(2,1))
        assert updated['InstanceId']==iid and updated['CoreCount']==2 and updated['ThreadsPerCore']==1
        assert instance(ec2,iid)['CpuOptions']==dict(cpu(2,1),AmdSevSnp='disabled')
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==iid
        error('IdempotentParameterMismatch',ec2.run_instances,**dict(request,CpuOptions=cpu(2,1)))
        process.kill();process.wait(timeout=10);start(emulator,vm_tools)
        assert instance(ec2,iid)['State']['Name']=='stopped'
        assert instance(ec2,iid)['CpuOptions']==dict(cpu(2,1),AmdSevSnp='disabled')
        ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'m6i.xlarge'})
        assert instance(ec2,iid)['CpuOptions']['ThreadsPerCore']==1
        ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'t3.small'})
        assert instance(ec2,iid)['CpuOptions']==dict(cpu(1,2),AmdSevSnp='disabled')
        ec2.modify_instance_cpu_options(InstanceId=iid,NestedVirtualization='disabled')
        assert instance(ec2,iid)['CpuOptions']['NestedVirtualization']=='disabled'
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
        error('InvalidState',ec2.modify_instance_cpu_options,InstanceId=iid,**cpu(1,1))
    finally:
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER IF EXISTS reject_cpu_update')
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes'] and not list(database.with_suffix('.ec2').iterdir())


def test_explicit_defaults_survive_type_changes_but_automatic_defaults_follow_type(emulator,vm_tools):
    _,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2);ids=[]
    tid=ec2.create_launch_template(LaunchTemplateName='explicit-default-cpu',LaunchTemplateData={'CpuOptions':cpu(1,2)})['LaunchTemplate']['LaunchTemplateId']
    try:
        for source in ['explicit','template','automatic']:
            kwargs={'CpuOptions':cpu(1,2)} if source=='explicit' else {'LaunchTemplate':{'LaunchTemplateId':tid}} if source=='template' else {}
            iid=ec2.run_instances(ImageId=AMI,InstanceType='c6i.large',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],**kwargs)['Instances'][0]['InstanceId'];ids.append(iid)
            ec2.get_waiter('instance_running').wait(InstanceIds=[iid],WaiterConfig={'Delay':1,'MaxAttempts':90})
            ec2.stop_instances(InstanceIds=[iid],Force=True)
            ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'c6i.xlarge'})
            assert instance(ec2,iid)['CpuOptions']==cpu(2 if source=='automatic' else 1,2)
            # A deliberate update to the type's defaults must also retain that choice.
            ec2.modify_instance_cpu_options(InstanceId=iid,**cpu(2,2))
            ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'m6i.2xlarge'})
            assert instance(ec2,iid)['CpuOptions']==cpu(2,2)
            ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'t2.small'})
            assert instance(ec2,iid)['CpuOptions']==cpu(1,1)
            ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':'c6i.xlarge'})
            assert instance(ec2,iid)['CpuOptions']==cpu(2,2)
    finally:
        for iid in ids:ec2.terminate_instances(InstanceIds=[iid],Force=True)
        ec2.delete_launch_template(LaunchTemplateId=tid)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
