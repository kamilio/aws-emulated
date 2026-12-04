import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_eks import runtime, start, kubernetes, client
from test_eks_nodegroups import nodes, group_wait, eventually


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_terraform_managed_workers_lifecycle(runtime, emulator, tmp_path, version):
    lifecycle(runtime,emulator,tmp_path,version)


def lifecycle(runtime,emulator,tmp_path,version,scaling_endpoint=None,restart_scaling=None,ec2_endpoint=None,restart_ec2=None,iam_endpoint=None,sts_endpoint=None,restart_iam=None,restart_sts=None,logs_endpoint=None,restart_logs=None,control_logs=False):
    process, endpoint, _, _ = runtime
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks-nodegroups',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version == '5.100.0':
        config = work/'main.tf'; config.write_text(config.read_text().replace('= 6.74.0','= '+version))
        lock = work/'.terraform.lock.hcl'
        kubernetes_lock = lock.read_text().split('provider "registry.terraform.io/hashicorp/kubernetes"',1)[1]
        lock.write_text(Path('tests/terraform/provider-compatibility/5.100.0.lock.hcl').read_text()+'\nprovider "registry.terraform.io/hashicorp/kubernetes"'+kubernetes_lock)
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    endpoints = {key:value for key,value in [('autoscaling',scaling_endpoint),('ec2',ec2_endpoint),('iam',iam_endpoint),('sts',sts_endpoint),('logs',logs_endpoint)] if value}
    if endpoints:variables += ['-var=service_endpoints='+json.dumps(endpoints)]
    if logs_endpoint:variables += ['-var=manage_logs=true']
    if control_logs:variables += ['-var=control_plane_logs=["api"]']
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=1200 if os.environ.get('AWS_MOCK_EKS_NATIVE') == 'true' else 600)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs()
    if logs_endpoint:
        from test_discovered_logs import events, until
        logs = client(logs_endpoint,'logs')
        log_groups = ['/aws/eks/app/cluster','/aws/eks/app/nodegroup/workers','/aws/containerinsights/app/application']
        for group in log_groups:
            until(lambda:events(logs,group),timeout=60)
        retained_event = events(logs,log_groups[0])[0]['eventId']
        if control_logs:until(lambda:any(e['logStreamName'].startswith('kube-apiserver-') for e in events(logs,log_groups[0])),timeout=60)
        for key in ['cluster','nodegroup/workers']:
            address = 'aws_cloudwatch_log_group.runtime['+json.dumps(key)+']'
            subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
            run('import',address,'/aws/eks/app/'+key)
        subprocess.check_call([terraform,'state','rm','aws_cloudwatch_log_group.application[0]'],cwd=work,stdout=subprocess.DEVNULL)
        run('import','aws_cloudwatch_log_group.application[0]',log_groups[2])
        assert 'No changes' in run('plan','-detailed-exitcode')
    assert before['nodegroups'] == ['workers']
    assert len(before['worker_instance_ids']) == 1
    assert before['worker_asg'].startswith('eks-workers-')
    assert before['worker_template'].startswith('lt-')
    api = client(endpoint); admin, server = kubernetes(endpoint,tmp_path)
    asg = client(scaling_endpoint or endpoint,'autoscaling'); ec2 = client(ec2_endpoint or endpoint,'ec2')
    filters = [{'Name':'auto-scaling-group','Values':[before['worker_asg']]},{'Name':'key','Values':['worker-purpose']}]
    def group_tag(value):
        assert asg.describe_tags(Filters=filters)['Tags'] == [{'ResourceId':before['worker_asg'],'ResourceType':'auto-scaling-group','Key':'worker-purpose','Value':value,'PropagateAtLaunch':True}]
    def instance_tag(iid):
        instance = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return {t['Key']:t['Value'] for t in instance.get('Tags',[])}.get('worker-purpose')
    group_tag('initial')
    cluster_group=before['cluster_security_group']
    def worker_groups(ids):
        reservations=ec2.describe_instances(InstanceIds=ids)['Reservations']
        assert all([g['GroupId'] for g in i['SecurityGroups']]==[cluster_group] for r in reservations for i in r['Instances'])
    worker_groups(before['worker_instance_ids'])
    assert {'Key':'application','Value':'initial'} in ec2.describe_security_groups(GroupIds=[cluster_group])['SecurityGroups'][0]['Tags']
    subprocess.check_call([terraform,'state','rm','aws_vpc_security_group_ingress_rule.cluster','aws_ec2_tag.cluster'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_vpc_security_group_ingress_rule.cluster',before['cluster_security_rule'])
    run('import','aws_ec2_tag.cluster',cluster_group+',application')
    # The tag is created after the node group becomes active. Existing instances keep their tags.
    assert instance_tag(before['worker_instance_ids'][0]) is None
    def workload():
        items = admin.get(server+'/api/v1/namespaces/default/pods',params={'labelSelector':'app=workload'},timeout=15).json()['items']
        return next((p for p in items if p['status']['phase']=='Running' and not p['metadata'].get('deletionTimestamp')),None)
    deployed = eventually(workload)
    assert nodes(admin,server,'workers')[0]['spec']['providerID'].endswith('/'+before['worker_instance_ids'][0])
    assert deployed['spec']['nodeName'] == nodes(admin,server,'workers')[0]['metadata']['name']
    assert admin.get(server+'/api/v1/namespaces/default/pods/'+deployed['metadata']['name']+'/log',timeout=20).text == 'terraform-workers\n'
    def workload_identity(pod):
        response=admin.get(server+'/api/v1/namespaces/default/pods/'+pod['metadata']['name']+'/log',params={'container':'identity'},timeout=20)
        response.raise_for_status();value=response.json()
        assert value['method']=='assume-role-with-web-identity'
        assert value['arn'].startswith('arn:aws:sts::000000000000:assumed-role/workload/')
    workload_identity(deployed)
    def application_logs(pod):
        prefix='default/'+pod['metadata']['name']+'/'+pod['metadata']['uid']+'/'
        output=until(lambda:[e for e in events(logs,log_groups[2]) if e['logStreamName']==prefix+'app/0/stdout' and e['message']=='terraform-workers\n'],timeout=90)
        assert len(output)==1
        identity=until(lambda:[e for e in events(logs,log_groups[2]) if e['logStreamName']==prefix+'identity/0/stdout'],timeout=90)
        assert len(identity)==1 and json.loads(identity[0]['message'])['method']=='assume-role-with-web-identity'
        return output[0]['eventId']
    if logs_endpoint:retained_application=application_logs(deployed)
    subprocess.check_call([terraform,'state','rm','kubernetes_service_account_v1.workload'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','kubernetes_service_account_v1.workload','default/workload')

    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_eks_node_group.workers'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_eks_node_group.workers','app:workers')
    subprocess.check_call([terraform,'state','rm','aws_autoscaling_group_tag.workers'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_autoscaling_group_tag.workers',before['worker_asg']+',worker-purpose')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated','-var=desired=2']
    if control_logs:variables += ['-var=control_plane_logs=["api","audit"]']
    run('apply','-auto-approve')
    current = nodes(admin,server,'workers')
    assert len(current) == 2
    assert all(n['metadata']['labels']['stage']=='updated' for n in current)
    assert all({'key':'dedicated','value':'updated','effect':'NoSchedule'} in n['spec']['taints'] for n in current)
    after = outputs()
    if control_logs:
        from test_eks_control_logs import audit, create
        create(admin,server,'namespaces','terraform-audit')
        until(lambda:audit(logs,'terraform-audit'),timeout=60)
    if logs_endpoint:
        assert all(g['retentionInDays']==7 for g in logs.describe_log_groups()['logGroups'])
        for group in log_groups:
            assert logs.list_tags_log_group(logGroupName=group)['tags']['stage']=='updated'
    assert len(after['worker_instance_ids']) == 2
    worker_groups(after['worker_instance_ids'])
    assert {'Key':'application','Value':'updated'} in ec2.describe_security_groups(GroupIds=[cluster_group])['SecurityGroups'][0]['Tags']
    added = set(after['worker_instance_ids']) - set(before['worker_instance_ids'])
    assert len(added) == 1 and all(instance_tag(iid)=='initial' for iid in added)
    variables += ['-var=worker_tag=updated']
    run('apply','-auto-approve'); group_tag('updated')
    assert all(instance_tag(iid)=='initial' for iid in added)
    assert {k:v for k,v in after.items() if k!='worker_instance_ids'} == {k:v for k,v in before.items() if k!='worker_instance_ids'}
    # Repair control-plane drift and verify the change reaches native workers.
    api.update_nodegroup_config(clusterName='app',nodegroupName='workers',labels={'addOrUpdateLabels':{'stage':'drift'}},scalingConfig={'desiredSize':1})
    group_wait(api)
    remaining = {i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[before['worker_asg']])['AutoScalingGroups'][0]['Instances']}
    api.untag_resource(resourceArn=before['nodegroup_arn'],tagKeys=['stage'])
    run('apply','-auto-approve')
    assert len(nodes(admin,server,'workers')) == 2
    replaced = set(outputs()['worker_instance_ids']) - remaining
    assert len(replaced) == 1 and all(instance_tag(iid)=='updated' for iid in replaced)
    asg.delete_tags(Tags=[{'ResourceId':before['worker_asg'],'ResourceType':'auto-scaling-group','Key':'worker-purpose'}])
    assert asg.describe_tags(Filters=filters)['Tags'] == []
    run('apply','-auto-approve'); group_tag('updated')
    assert all(n['metadata']['labels']['stage']=='updated' for n in nodes(admin,server,'workers'))
    assert 'No changes' in run('plan','-detailed-exitcode')
    workload_identity(eventually(workload))
    if logs_endpoint:application_logs(eventually(workload))
    uid = eventually(workload)['metadata']['uid']
    if control_logs:
        variables += ['-var=control_plane_logs=[]']
        run('apply','-auto-approve')
        assert eventually(workload)['metadata']['uid']==uid
        assert not any(e['enabled'] for e in api.describe_cluster(name='app')['cluster']['logging']['clusterLogging'])
        assert audit(logs,'terraform-audit')
    for restart_owner in [restart_scaling,restart_ec2,restart_iam,restart_sts,restart_logs]:
        if restart_owner:
            restart_owner()
            assert 'No changes' in run('plan','-detailed-exitcode')
            assert eventually(workload)['metadata']['uid'] == uid
    process.kill(); process.wait(timeout=15); start(emulator)
    eventually(lambda:admin.get(server+'/readyz',timeout=10).status_code==200,timeout=600)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert eventually(workload)['metadata']['uid'] == uid
    group_tag('updated')
    if logs_endpoint:
        assert retained_event in {e['eventId'] for e in events(logs,log_groups[0])}
        assert retained_application in {e['eventId'] for e in events(logs,log_groups[2])}
        application_logs(eventually(workload))
        for group in log_groups:assert events(logs,group)
    run('destroy','-auto-approve')
    assert api.list_clusters()['clusters'] == []
    assert asg.describe_tags(Filters=filters)['Tags'] == []
    assert not ec2.describe_security_groups(Filters=[{'Name':'group-id','Values':[cluster_group]}])['SecurityGroups']
    if logs_endpoint:assert logs.describe_log_groups()['logGroups']==[]
