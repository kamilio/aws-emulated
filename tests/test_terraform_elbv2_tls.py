import json
import os
import shutil
import ssl
import subprocess
from pathlib import Path

import pytest

from test_acm import certificate, client as acm_client, material
from test_elbv2 import client, free_port
from test_elbv2_tls import request
from test_discovered_logs import services


@pytest.mark.parametrize("independent", [False,True], ids=["combined","independent"])
@pytest.mark.parametrize("version", ["5.100.0","6.74.0"])
def test_terraform_https_listener_sni_updates_import_restart_destroy(emulator, tmp_path, services, independent, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    binary=None
    if independent:
        binary=os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_ELBV2_CERTIFICATE_BINARY')
        ep,ee,_=services('ec2');ap,ae,_=services('acm')
        process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    else:
        process,endpoint,_=emulator();ee=ae=endpoint
    api = client(endpoint); acm = acm_client(ae); port = free_port()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elbv2-tls', work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    root = certificate('Terraform TLS root', ca=True)
    def write_cert(name):
        pair = certificate(name + '.local', issuer=root, algorithm='ec' if name == 'secure' else 'rsa')
        values = material(pair, [root])
        for path, key in [(name+'-cert.pem','Certificate'),(name+'-key.pem','PrivateKey'),('chain.pem','CertificateChain')]:
            (work/path).write_bytes(values[key])
        return pair[0].serial_number
    serials = {name:write_cert(name) for name in ['app','secure']}
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=dict(os.environ,TMPDIR=str(tmp_path.parent.resolve())),text=True,capture_output=True,timeout=180)
        assert result.returncode == 0, (result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables = ['-var=endpoint='+endpoint, f'-var=listener_port={port}']
    if independent:variables += ['-var=service_endpoints='+json.dumps({'ec2':ee,'acm':ae,'elbv2':endpoint})]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    initial = output()
    def check(revision):
        for name,serial in serials.items():
            _,body,peer,_ = request(initial['address'],port,root,name=name+'.local')
            assert peer.serial_number == serial and body == f'Terraform TLS {revision}'.encode()
    check('one')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for resource, identifier in [('aws_lb_listener.app',initial['listener']),('aws_lb_listener_certificate.secure',initial['listener']+'_'+initial['certificates']['secure'])]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,text=True,capture_output=True,check=True)
        run('import',*variables,resource,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    serials['app'] = write_cert('app');port = free_port();variables[1] = f'-var=listener_port={port}'
    variables += ['-var=revision=two','-var=ssl_policy=ELBSecurityPolicy-TLS13-1-3-2021-06']
    run('apply','-auto-approve',*variables)
    assert output() == initial
    check('two')
    with pytest.raises(ssl.SSLError):
        request(initial['address'],port,root,version=ssl.TLSVersion.TLSv1_2)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    if independent:
        ap.kill();ap.wait(timeout=15);services('acm')
        ep.kill();ep.wait(timeout=15);services('ec2')
    check('two')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.describe_load_balancers()['LoadBalancers'] == []
    assert acm.list_certificates(Includes={'keyTypes':['RSA_2048','EC_prime256v1']})['CertificateSummaryList'] == []
