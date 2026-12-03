import json
import os
import shutil
import socket
import subprocess
from pathlib import Path

import pytest

from test_acm import certificate, material
from test_elbv2 import client, free_port
from test_elbv2_network import echo, exact
from test_elbv2_tls import connect
from test_discovered_logs import services, until
from test_elbv2_discovered_role import ROLE, usage
from test_iam_service_linked import delete
from test_rds_discovered_network import count
from test_sns import client as aws_client


@pytest.mark.parametrize('independent,version', [(False,'5.100.0'),(False,'6.70.0'),(False,'6.74.0'),(True,'5.100.0'),(True,'6.74.0')])
def test_terraform_network_tcp_tls_import_update_restart_destroy(emulator, tmp_path, version, services, independent):
    binary = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if independent:
        ep,_,_=services('ec2');ip,ie,_=services('iam');ap,_,_=services('acm')
        process,endpoint,database=services('elasticloadbalancing');iam=aws_client(ie,'iam')
        def restart():
            for proc,name in [(process,'elasticloadbalancing'),(ep,'ec2'),(ip,'iam'),(ap,'acm')]:
                proc.kill();proc.wait(timeout=15);services(name)
    else:
        process,endpoint,database=emulator(executable=binary)
        def restart():
            process.kill();process.wait(timeout=15);emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elbv2-network', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    root = certificate('Terraform network root', ca=True)
    def write_certificate():
        values = material(certificate(issuer=root), [root])
        for filename, key in [('key.pem','PrivateKey'), ('cert.pem','Certificate'), ('chain.pem','CertificateChain')]:
            (work / filename).write_bytes(values[key])
    write_certificate()
    tcp_port, tls_port = free_port(), free_port()
    with echo(b'N') as (backend_port, _):
        variables = ['-var=endpoint=' + endpoint, f'-var=listener_port={tcp_port}', f'-var=tls_port={tls_port}', f'-var=backend_port={backend_port}']
        if independent:variables += ['-var=service_endpoints='+json.dumps(services.endpoints)]
        def run(*args, configured=True):
            result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])],
                cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, (result.stdout + result.stderr)[-6000:]
            return result.stdout
        def output():
            return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        run('init', '-lockfile=readonly', configured=False); run('apply', '-auto-approve')
        saved = output()
        if independent:
            identity=iam.get_role(RoleName=ROLE)['Role']['RoleId']
            assert saved['service_role_arn']==iam.get_role(RoleName=ROLE)['Role']['Arn']
            usage(iam,[saved['lb']])
        def check(alpn):
            with socket.create_connection((saved['address'], tcp_port), timeout=5) as stream:
                assert exact(stream, 1) == b'N'; stream.sendall(b'Terraform TCP'); assert exact(stream, 13) == b'Terraform TCP'
            with connect(saved['address'], tls_port, root, alpn=('h2','http/1.1')) as stream:
                assert stream.selected_alpn_protocol() == alpn and exact(stream, 1) == b'N'
                stream.sendall(b'Terraform TLS'); assert exact(stream, 13) == b'Terraform TLS'
        check('h2')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for resource, key in [('aws_lb.app','lb'), ('aws_lb_target_group.app','group'), ('aws_lb_listener.tcp','tcp'), ('aws_lb_listener.tls','tls')]:
            subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
            result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, saved[key]], cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, (result.stdout + result.stderr)[-6000:]
        assert 'No changes' in run('plan', '-detailed-exitcode')
        write_certificate(); tcp_port = free_port(); variables[1] = f'-var=listener_port={tcp_port}'
        variables += ['-var=revision=two', '-var=alpn=HTTP1Only', '-var=idle_timeout=120']
        run('apply', '-auto-approve'); check('http/1.1')
        assert output() == saved
        attrs = {r['Key']:r['Value'] for r in api.describe_listener_attributes(ListenerArn=saved['tcp'])['Attributes']}
        assert attrs == {'tcp.idle_timeout.seconds': '120'}
        restart()
        if independent:
            assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity
            usage(iam,[saved['lb']])
        check('http/1.1')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert api.describe_load_balancers()['LoadBalancers'] == []
        assert api.describe_target_groups()['TargetGroups'] == []

        if independent:
            until(lambda:count(database,'elbv2_roles')==0 and count(database,'elbv2_networks')==0)
            assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
