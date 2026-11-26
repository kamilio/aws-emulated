import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_sts import client


@pytest.mark.parametrize('version',['5.100.0','6.70.0'])
def test_terraform_oidc_import_updates_replacement_restart_destroy(emulator,tmp_path,version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api = client('iam',endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/iam-oidc',work)
    if version != '6.70.0':
        main = work / 'main.tf'; main.write_text(main.read_text().replace('6.70.0',version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version+'.lock.hcl'),work / '.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first = output();assert first['url']=='issuer.example/Project'
    assert set(first['clients'])=={'application','worker'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_iam_openid_connect_provider.identity'],cwd=work,check=True,capture_output=True)
    imported = subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_iam_openid_connect_provider.identity',first['arn']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=label=updated','-var=audience=updated-app','-var=thumbprint='+'b'*40]
    run('apply','-auto-approve')
    data = api.get_open_id_connect_provider(OpenIDConnectProviderArn=first['arn'])
    assert set(data['ClientIDList'])=={'updated-app','worker'}
    assert data['ThumbprintList']==['b'*40]
    assert {t['Key']:t['Value'] for t in data['Tags']}=={'Environment':'local','Stage':'updated'}
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=issuer_path=project'];run('apply','-auto-approve')
    second=output();assert second['arn']!=first['arn']
    assert api.list_open_id_connect_providers()['OpenIDConnectProviderList']==[{'Arn':second['arn']}]
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_open_id_connect_providers()['OpenIDConnectProviderList']==[]
