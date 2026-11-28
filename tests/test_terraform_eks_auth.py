import json
import shutil
import subprocess
import time
from pathlib import Path

import requests
from test_eks import runtime, start, kubernetes, client
from test_eks_auth import token


def test_terraform_aws_eks_tokens_with_kubernetes_provider(runtime, emulator, tmp_path):
    process, endpoint, _, _ = runtime
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks-auth',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0] != 'init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=600)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout
    def outputs(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs()
    admin, server = kubernetes(endpoint,tmp_path)
    session = requests.Session(); session.trust_env = False; session.verify = admin.verify
    session.headers['Authorization'] = 'Bearer '+token(endpoint=endpoint)
    path = server+'/api/v1/namespaces/application/configmaps/settings'
    assert session.get(path,timeout=15).json()['data'] == {'environment':'initial'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource, identifier in [('kubernetes_namespace_v1.app','application'),('kubernetes_config_map_v1.app','application/settings')]:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated']
    run('apply','-auto-approve')
    value = session.get(path,timeout=15).json(); assert value['data'] == {'environment':'updated'}
    value['data']['environment'] = 'drift'
    session.put(path,json=value,timeout=15).raise_for_status()
    run('apply','-auto-approve')
    assert session.get(path,timeout=15).json()['data'] == {'environment':'updated'}
    process.kill(); process.wait(timeout=15); start(emulator)
    deadline = time.monotonic()+90
    while time.monotonic() < deadline:
        try:
            response = session.get(path,timeout=10)
            if response.status_code == 200: break
        except requests.RequestException: pass
        time.sleep(.5)
    else: raise AssertionError('Bearer access did not recover after restart')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert outputs() == before
    assert session.get(server+'/api/v1/namespaces/application',timeout=15).json()['metadata']['uid'] == before['namespace_uid']
    # A token data source depending on a cluster with pending changes becomes
    # unknown during refresh. Preserve the real provider failure rather than
    # accepting anonymous Kubernetes requests to hide it.
    result = subprocess.run([terraform,'apply','-input=false','-no-color',*variables,'-var=cluster_label=changed','-auto-approve'],cwd=work,text=True,capture_output=True,timeout=120)
    assert result.returncode != 0 and 'Unauthorized' in result.stderr, result.stdout+result.stderr
    assert client(endpoint).describe_cluster(name='app')['cluster']['tags']['stage'] == 'initial'
    assert session.get(path,timeout=15).json()['data'] == {'environment':'updated'}
    # A known cluster name lets Terraform refresh the token during cluster
    # updates. Exercise this configuration fix through a real apply and plan.
    config = work/'main.tf'
    original = 'data "aws_eks_cluster_auth" "app" { name = aws_eks_cluster.app.name }'
    assert original in config.read_text()
    config.write_text(config.read_text().replace(original, 'data "aws_eks_cluster_auth" "app" { name = "app" }'))
    variables += ['-var=cluster_label=changed']
    run('apply','-auto-approve')
    assert client(endpoint).describe_cluster(name='app')['cluster']['tags']['stage'] == 'changed'
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert session.get(path,timeout=15).json()['data'] == {'environment':'updated'}
    run('destroy','-auto-approve')
