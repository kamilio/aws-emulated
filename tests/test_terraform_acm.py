import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_acm import certificate, client, material


def test_terraform_acm_import_update_restart_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/acm', work)
    root = certificate('Terraform root', ca=True)
    def write_cert():
        value = material(certificate(issuer=root), [root])
        for name, key in [('cert.pem', 'Certificate'), ('key.pem', 'PrivateKey'), ('chain.pem', 'CertificateChain')]:
            (work / name).write_bytes(value[key])
        return value
    first = write_cert()
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, (result.stdout + result.stderr)[-10000:]
        return result.stdout + result.stderr
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    variables = ['-var=endpoint=' + endpoint]
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve', *variables)
    initial = output(); arn = initial['arn']
    assert initial['selected'] == arn
    assert api.get_certificate(CertificateArn=arn)['Certificate'].encode() == first['Certificate']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = write_cert(); variables.append('-var=revision=two')
    run('apply', '-auto-approve', *variables)
    assert output() == initial
    assert api.get_certificate(CertificateArn=arn)['Certificate'].encode() == second['Certificate']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert api.list_tags_for_certificate(CertificateArn=arn)['Tags'] == [{'Key': 'Environment', 'Value': 'local'}, {'Key': 'Revision', 'Value': 'two'}]
    run('destroy', '-auto-approve', *variables)
    assert api.list_certificates()['CertificateSummaryList'] == []
