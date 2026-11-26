import json
import shutil
import subprocess
from pathlib import Path

import pytest
from cryptography import x509

from test_acm import client
from test_acm_export import tls_connection


@pytest.mark.parametrize('export', ['DISABLED', 'ENABLED'])
def test_terraform_requested_acm_validation_update_replace_restart_destroy(emulator, tmp_path, export):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); api = client(endpoint)
    work = tmp_path/'terraform';shutil.copytree('tests/terraform/acm-request',work)
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode == 0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables = ['-var=endpoint='+endpoint, '-var=export='+export]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first = output(); assert first['arn']==first['selected'] and len(first['validation'])==3
    pem = api.get_certificate(CertificateArn=first['arn'])
    root = x509.load_pem_x509_certificate(pem['CertificateChain'].encode())
    x509.load_pem_x509_certificate(pem['Certificate'].encode()).verify_directly_issued_by(root)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert api.describe_certificate(CertificateArn=first['arn'])['Certificate']['Options']['Export'] == export
    if export == 'ENABLED':
        tls_connection(api.export_certificate(CertificateArn=first['arn'], Passphrase=b'terraform-export'), b'terraform-export', work, 'app.example.com')
    variables.append('-var=revision=two');run('apply','-auto-approve',*variables)
    assert output()==first
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_acm_certificate.app'],cwd=work,capture_output=True,check=True)
    run('import',*variables,'aws_acm_certificate.app',first['arn'])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables.append('-var=domain=replacement.example.com');run('apply','-auto-approve',*variables)
    second = output();assert second['arn']!=first['arn'] and second['arn']==second['selected']
    assert api.get_certificate(CertificateArn=second['arn'])['CertificateChain']==pem['CertificateChain']
    if export == 'ENABLED':
        tls_connection(api.export_certificate(CertificateArn=second['arn'], Passphrase=b'terraform-replaced'), b'terraform-replaced', work, 'replacement.example.com')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_certificates(Includes={'keyTypes':['EC_prime256v1']})['CertificateSummaryList']==[]
