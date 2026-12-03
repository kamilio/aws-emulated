import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_eks import client, runtime, start, kubernetes, wait
from test_discovered_logs import services
from test_service_discovery import publish
from test_eks_oidc import create_account, projected_token, assume


@pytest.mark.parametrize("version", ["6.74.0", "5.100.0"])
def test_terraform_real_eks_lifecycle(runtime, emulator, tmp_path, version):
    lifecycle(runtime, emulator, tmp_path, version)


@pytest.mark.parametrize("version", ["6.74.0", "5.100.0"])
def test_terraform_independent_eks_network_lifecycle(runtime, emulator, tmp_path, version, services):
    lifecycle(runtime, emulator, tmp_path, version, services)


def lifecycle(runtime, emulator, tmp_path, version, services=None):
    process, endpoint, database, owner = runtime
    owners = {}
    if services:
        for service in ['ec2','iam','sts']:owners[service] = services(service)[0]
        services.endpoints['eks'] = endpoint
        publish(tmp_path, services.endpoints)
        process.kill();process.wait(timeout=15)
        process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    sts_endpoint = services.endpoints['sts'] if services else endpoint
    api = client(endpoint)
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version == '5.100.0':
        path = work/'main.tf'
        path.write_text(path.read_text().replace('= 6.74.0', '= '+version).replace('  deletion_protection = var.protect\n', ''))
        shutil.copyfile('tests/terraform/provider-compatibility/5.100.0.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    if services:variables += ['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0] != 'init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=600)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def outputs(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs(); session, server = kubernetes(endpoint,tmp_path)
    assert before['endpoint'] == server == before['oidc_issuer']
    create_account(session,server,'app')
    jwt=projected_token(session,server)
    assert assume(sts_endpoint,before['pod_role'],jwt)['SubjectFromWebIdentityToken']=='system:serviceaccount:default:app'
    subprocess.check_call([terraform,'state','rm','aws_iam_openid_connect_provider.cluster','aws_iam_role.pod'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_iam_openid_connect_provider.cluster',before['oidc_provider'])
    run('import','aws_iam_role.pod','eks-pod')
    response = session.post(server+'/api/v1/namespaces/default/configmaps',json={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'persist'},'data':{'message':'terraform-created-real-cluster'}},timeout=20)
    assert response.status_code == 201, response.text
    identity = response.json()['metadata']['uid']
    assert 'No changes' in run('plan','-detailed-exitcode')
    if version != '5.100.0':
        subprocess.check_call([terraform,'state','rm','aws_eks_cluster.app'],cwd=work,stdout=subprocess.DEVNULL)
        run('import','aws_eks_cluster.app','app')
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated','-var=protect=true']
    run('apply','-auto-approve')
    assert api.describe_cluster(name='app')['cluster']['deletionProtection'] == (version != '5.100.0')
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.tag_resource(resourceArn=before['arn'],tags={'stage':'drift'})
    run('apply','-auto-approve')
    assert api.list_tags_for_resource(resourceArn=before['arn'])['tags'] == {'project':'local-kubernetes','stage':'updated'}
    process.kill(); process.wait(timeout=15)
    for service,child in owners.items():
        child.kill();child.wait(timeout=15);services(service)
    start(emulator)
    wait(api, 'ACTIVE', timeout=240)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert outputs() == before
    assert assume(sts_endpoint,before['pod_role'],jwt)['Provider']==server
    assert session.get(server+'/api/v1/namespaces/default/configmaps/persist',timeout=20).json()['metadata']['uid'] == identity
    variables[-1] = '-var=protect=false'
    run('apply','-auto-approve')
    if version == '5.100.0':
        # This provider imports its configuration-only bootstrap flag as false,
        # and then forces replacement against the default true configuration.
        # Keep that incompatibility explicit without applying the replacement.
        subprocess.check_call([terraform,'state','rm','aws_eks_cluster.app'],cwd=work,stdout=subprocess.DEVNULL)
        run('import','aws_eks_cluster.app','app')
        result = subprocess.run([terraform,'plan','-input=false','-no-color',*variables,'-detailed-exitcode','-out=import.tfplan'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode == 2, result.stdout+result.stderr
        plan = json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
        change = next(r['change'] for r in plan['resource_changes'] if r['address'] == 'aws_eks_cluster.app')
        assert change['actions'] == ['delete','create']
        assert change['replace_paths'] == [['bootstrap_self_managed_addons']]
        assert change['before']['bootstrap_self_managed_addons'] is False
        assert change['after']['bootstrap_self_managed_addons'] is True
        assert session.get(server+'/api/v1/namespaces/default/configmaps/persist',timeout=20).json()['metadata']['uid'] == identity
    run('destroy','-auto-approve')
    assert not api.list_clusters()['clusters']
