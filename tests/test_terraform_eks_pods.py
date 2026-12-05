"""Terraform-created pods call independently running AWS services through IRSA."""
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_eks import runtime, start, client, kubernetes
from test_eks_nodegroups import eventually
from test_eks_pod_identity import logs
from test_service_discovery import publish
from test_eks_discovered_pods import admission_ready


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_pods_use_independent_services(runtime, emulator, services, tmp_path, version, monkeypatch):
    temporary = tmp_path.parent/"terraform-tmp"
    temporary.mkdir(exist_ok=True)
    monkeypatch.setenv("TMPDIR", str(temporary))
    process, endpoint, database, _ = runtime
    processes = {name:services(name, bind='0.0.0.0')[0] for name in ['iam','sts','sqs','s3','logs']}
    services.endpoints['eks'] = endpoint
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks-pods', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version == '5.100.0':
        path = work/'main.tf'
        path.write_text(path.read_text().replace('= 6.74.0', '= '+version).replace('  deletion_protection = var.protect\n', ''))
        lock = work/'.terraform.lock.hcl'
        kubernetes_lock = lock.read_text().split('provider "registry.terraform.io/hashicorp/kubernetes"',1)[1]
        lock.write_text(Path('tests/terraform/provider-compatibility/5.100.0.lock.hcl').read_text()+'\nprovider "registry.terraform.io/hashicorp/kubernetes"'+kubernetes_lock)
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint, '-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0] != 'init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=1200 if os.environ.get("AWS_MOCK_EKS_NATIVE") == "true" else 600)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def outputs(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs()
    admin, server = kubernetes(endpoint, tmp_path)
    def pod():
        response = admin.get(server+'/api/v1/namespaces/default/pods',params={'labelSelector':'app=app'},timeout=15)
        response.raise_for_status()
        return next((p for p in response.json()['items'] if not p['metadata'].get('deletionTimestamp') and any(c['type']=='Ready' and c['status']=='True' for c in p['status'].get('conditions',[]))), None)
    def verify(message):
        current = eventually(pod)
        result = json.loads(logs(admin,server,current['metadata']['name'],'aws'))
        assert result['message'] == message
        identity = result['arn']
        assert identity.startswith('arn:aws:sts::000000000000:assumed-role/eks-pod/')
        sqs = client(services.endpoints['sqs'],'sqs')
        queue = sqs.get_queue_url(QueueName='eks-pods')['QueueUrl']
        def delivered():
            # Kubernetes may rerun an init container after a node reboot. Standard
            # SQS also permits duplicate delivery; every observed body must be valid.
            messages = sqs.receive_message(QueueUrl=queue,MaxNumberOfMessages=10).get('Messages',[])
            for item in messages:
                assert item['Body'] in {'initial', message}
                sqs.delete_message(QueueUrl=queue,ReceiptHandle=item['ReceiptHandle'])
            return any(item['Body'] == message for item in messages)
        eventually(delivered)
        assert client(services.endpoints['s3'],'s3').get_object(Bucket='eks-pods',Key=message)['Body'].read() == message.encode()
        assert client(services.endpoints['logs'],'logs').get_log_events(logGroupName='/eks-pods',logStreamName=message)['events'][0]['message'] == message
        return current['metadata']['uid']
    initial = verify('initial')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource, identifier in [('aws_iam_openid_connect_provider.cluster',before['oidc_provider']),('aws_iam_role.pod','eks-pod'),('kubernetes_service_account_v1.app','default/app'),('kubernetes_deployment_v1.app','default/app')]:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identifier)
    # The Kubernetes provider cannot read its local wait preference from the API.
    # Assert the exact import-only change before reconciling it without a rollout.
    imported = subprocess.run([terraform,'plan','-input=false','-no-color',*variables,'-detailed-exitcode','-out=import.tfplan'],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode == 2, imported.stdout+imported.stderr
    plan = json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    changes = [r for r in plan['resource_changes'] if r['change']['actions'] != ['no-op']]
    assert [r['address'] for r in changes] == ['kubernetes_deployment_v1.app'], changes
    change = changes[0]['change']
    assert change['actions'] == ['update']
    assert change['before']['wait_for_rollout'] is None
    assert change['after'] == dict(change['before'], wait_for_rollout=True)
    run('apply','-auto-approve')
    assert pod()['metadata']['uid'] == initial
    assert 'No changes' in run('plan','-detailed-exitcode')
    for name, source in processes.items():
        source.kill(); source.wait(timeout=15); services(name, bind='0.0.0.0')
    process.kill(); process.wait(timeout=15); start(emulator)
    admission_ready(database)
    eventually(lambda: admin.get(server+'/readyz', timeout=10).status_code == 200)
    eventually(lambda: not client(endpoint).describe_cluster(name='app')['cluster']['health']['issues'])
    assert eventually(pod)['metadata']['uid'] == initial
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert outputs() == before
    variables += ['-var=label=updated']
    run('apply','-auto-approve')
    assert verify('updated') != initial
    assert outputs()['deployment_uid'] == before['deployment_uid']
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint).list_clusters()['clusters'] == []
    assert client(services.endpoints['sqs'],'sqs').list_queues().get('QueueUrls',[]) == []
    assert client(services.endpoints['s3'],'s3').list_buckets()['Buckets'] == []
