import json
import sqlite3
import shutil
import subprocess
import time
from pathlib import Path

import pytest
import requests
from test_eks import runtime, start, kubernetes, client
from test_eks_auth import token
from test_discovered_logs import services
from test_sts import trust


@pytest.mark.parametrize("version", ["6.74.0", "5.100.0"])
@pytest.mark.parametrize("independent", [False, True])
def test_terraform_eks_access_entry_policy_and_mode_lifecycle(runtime, emulator, services, tmp_path, version, independent):
    process, endpoint, database, _ = runtime
    processes = {}
    iam_endpoint = endpoint
    if independent:
        for name in ['iam','sts']: processes[name] = services(name)[0]
        iam_endpoint = services.endpoints['iam']
        process.kill(); process.wait(timeout=15)
        process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
        role = client(iam_endpoint,'iam').create_role(RoleName='terraform-creator',Path='/teams/',AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/eks-access',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version == '5.100.0':
        config = work/'main.tf'
        config.write_text(config.read_text().replace('= 6.74.0', '= '+version))
        lock = work/'.terraform.lock.hcl'
        kubernetes_lock = lock.read_text().split('provider "registry.terraform.io/hashicorp/kubernetes"',1)[1]
        lock.write_text(Path('tests/terraform/provider-compatibility/5.100.0.lock.hcl').read_text()+'\nprovider "registry.terraform.io/hashicorp/kubernetes"'+kubernetes_lock)
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    if independent: variables += ['-var=service_endpoints='+json.dumps(services.endpoints),'-var=role_arn='+role['Arn']]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0] != 'init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=600)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout
    def outputs(): return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs()
    api = client(endpoint); iam = client(iam_endpoint,'iam')
    if independent:
        with sqlite3.connect(database) as sql:
            creator=json.loads(sql.execute("SELECT json_extract(internal,'$.creator') FROM eks_clusters").fetchone()[0])
        assert creator == {'arn':role['Arn'],'id':role['RoleId']}
    credentials = iam.create_access_key(UserName='reader')['AccessKey']
    admin, server = kubernetes(endpoint,tmp_path)
    session = requests.Session(); session.trust_env = False; session.verify = admin.verify
    def read(path, code):
        deadline = time.monotonic()+30
        while time.monotonic() < deadline:
            try:
                response = session.get(server+path,headers={'Authorization':'Bearer '+token(credentials=credentials)},timeout=15)
                if response.status_code == code: return response
            except requests.ConnectionError:
                if time.monotonic() >= deadline: raise
            time.sleep(.2)
        raise AssertionError((code,response.status_code,response.text))
    path = '/api/v1/namespaces/application/configmaps/settings'
    assert read(path,200).json()['data'] == {'environment':'initial'}
    read('/api/v1/namespaces/default/configmaps',403)
    assert 'No changes' in run('plan','-detailed-exitcode')
    imports = [('aws_eks_access_entry.reader','app:'+before['principal']),('aws_eks_access_policy_association.reader','app#'+before['principal']+'#'+before['policy'])]
    for resource, identifier in imports:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated','-var=group=updated','-var=namespace=default','-var=mode=API']
    run('apply','-auto-approve')
    entry = api.describe_access_entry(clusterName='app',principalArn=before['principal'])['accessEntry']
    assert entry['username'] == 'reader:updated' and entry['kubernetesGroups'] == ['updated']
    assert entry['tags'] == {'stage':'updated','project':'local-kubernetes'}
    read(path,403); read('/api/v1/namespaces/default/configmaps',200)
    api.update_access_entry(clusterName='app',principalArn=before['principal'],username='drift',kubernetesGroups=[])
    api.associate_access_policy(clusterName='app',principalArn=before['principal'],policyArn=before['policy'],accessScope={'type':'cluster'})
    api.untag_resource(resourceArn=before['entry'],tagKeys=['stage'])
    run('apply','-auto-approve')
    read(path,403); read('/api/v1/namespaces/default/configmaps',200)
    assert 'No changes' in run('plan','-detailed-exitcode')
    for name, source in processes.items():
        source.kill(); source.wait(timeout=10); services(name)
    process.kill(); process.wait(timeout=15); start(emulator)
    read('/api/v1/namespaces/default/configmaps',200)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert outputs() == before
    # External association/entry removal must recreate grants with a new entry ID.
    api.delete_access_entry(clusterName='app',principalArn=before['principal'])
    read('/api/v1/namespaces/default/configmaps',401)
    run('apply','-auto-approve')
    assert outputs()['entry'] != before['entry']
    read('/api/v1/namespaces/default/configmaps',200); read(path,403)
    assert 'No changes' in run('plan','-detailed-exitcode')
    iam.delete_access_key(UserName='reader',AccessKeyId=credentials['AccessKeyId'])
    run('destroy','-auto-approve')
    assert api.list_clusters()['clusters'] == []
    if independent: iam.delete_role(RoleName=role['RoleName'])
