import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_regional_replica_crypto_import_updates_restart_and_destroy(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/kms-multiregion',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');initial=outputs()
    key=initial['key_id'];assert key==initial['replica_id'] and key.startswith('mrk-')
    assert initial['key_arn']!=initial['replica_arn']
    ciphertext=primary.encrypt(KeyId=key,Plaintext=b'Terraform replicated key')['CiphertextBlob']
    assert replica.decrypt(CiphertextBlob=ciphertext)['Plaintext']==b'Terraform replicated key'
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_kms_key.app',key),('aws_kms_replica_key.replica',key),('aws_kms_alias.app','alias/terraform-local-app'),('aws_kms_alias.replica','alias/terraform-local-app')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        run('import',address,identifier)
    run('apply','-auto-approve')
    variables+=['-var=description=Updated regional key','-var=replica_enabled=false'];run('apply','-auto-approve')
    assert replica.describe_key(KeyId=key)['KeyMetadata']['KeyState']=='Disabled'
    assert primary.describe_key(KeyId=key)['KeyMetadata']['KeyState']=='Enabled'
    variables.pop();run('apply','-auto-approve')
    primary.rotate_key_on_demand(KeyId=key)
    assert replica.decrypt(CiphertextBlob=ciphertext)['Plaintext']==b'Terraform replicated key'
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert outputs()==initial
    assert 'No changes' in run('plan','-detailed-exitcode')
    replica.update_key_description(KeyId=key,Description='drift');run('apply','-auto-approve')
    assert replica.describe_key(KeyId=key)['KeyMetadata']['Description']=='Updated regional key replica'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert primary.describe_key(KeyId=key)['KeyMetadata']['KeyState']=='PendingReplicaDeletion'
    assert replica.describe_key(KeyId=key)['KeyMetadata']['KeyState']=='PendingDeletion'
    for api in [primary,replica]:assert api.list_aliases(KeyId=key)['Aliases']==[]
