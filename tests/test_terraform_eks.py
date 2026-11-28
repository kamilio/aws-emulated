import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_eks import client, runtime, start, kubernetes


def test_terraform_real_eks_lifecycle(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    api = client(endpoint)
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0] != 'init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=600)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def outputs(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs(); session, server = kubernetes(endpoint,tmp_path)
    assert before['endpoint'] == server
    response = session.post(server+'/api/v1/namespaces/default/configmaps',json={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'persist'},'data':{'message':'terraform-created-real-cluster'}},timeout=20)
    assert response.status_code == 201, response.text
    identity = response.json()['metadata']['uid']
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_eks_cluster.app'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_eks_cluster.app','app')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated','-var=protect=true']
    run('apply','-auto-approve')
    assert api.describe_cluster(name='app')['cluster']['deletionProtection']
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.tag_resource(resourceArn=before['arn'],tags={'stage':'drift'})
    run('apply','-auto-approve')
    assert api.list_tags_for_resource(resourceArn=before['arn'])['tags'] == {'project':'local-kubernetes','stage':'updated'}
    process.kill(); process.wait(timeout=15); start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert outputs() == before
    assert session.get(server+'/api/v1/namespaces/default/configmaps/persist',timeout=20).json()['metadata']['uid'] == identity
    variables[-1] = '-var=protect=false'
    run('apply','-auto-approve'); run('destroy','-auto-approve')
    assert not api.list_clusters()['clusters']
