import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_rotation_preserves_identity_ciphertext_and_zero_drift(emulator,tmp_path,version):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/kms',work)
    main = work/'main.tf'; main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve'); initial = outputs()
    ciphertext = api.encrypt(KeyId=initial['key_id'],Plaintext=b'Terraform rotation')['CiphertextBlob']
    for _ in range(3):api.rotate_key_on_demand(KeyId=initial['key_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert api.get_key_rotation_status(KeyId=initial['key_id'])['RotationPeriodInDays'] == 180
    subprocess.run([terraform,'state','rm','aws_kms_key.app'],cwd=work,check=True,capture_output=True)
    run('import','aws_kms_key.app',initial['key_id']);run('apply','-auto-approve')
    variables += ['-var=description=Rotated application key'];run('apply','-auto-approve')
    assert outputs() == initial
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'Terraform rotation'
    assert len(api.list_key_rotations(KeyId=initial['key_id'])['Rotations']) == 3
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.describe_key(KeyId=initial['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
