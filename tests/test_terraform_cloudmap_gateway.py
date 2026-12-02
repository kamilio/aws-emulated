"""HTTP private integrations use a live VPC association owned by independent DNS."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_cloudmap_independent_gateway import independent_gateway, services
from test_elbv2 import backend
from test_route53 import client as route53
from test_servicediscovery import client as cloud_client
from test_sns import client


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_private_gateway_lifecycle(independent_gateway, emulator, services, tmp_path, monkeypatch, version):
    process, endpoint, _, rp, r53, _, source, args = independent_gateway
    temporary = tmp_path.parent / 'tf-tmp'; temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR', str(temporary))
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudmap-gateway', work)
    config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'), work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    with backend('one') as (one, _), backend('two') as (two, _):
        variables = ['-var=service_endpoints='+json.dumps(services.endpoints), '-var=port='+str(one)]
        def run(*args):
            result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=300)
            assert result.returncode == 0, result.stdout+result.stderr
            return result.stdout
        def output():
            return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'], cwd=work)).items()}
        def check(label):
            for key in ['endpoint', 'definition_endpoint']:
                response = requests.get(output()[key]+'/actual-http', timeout=8)
                assert response.status_code == 200, response.text
                assert response.json()['backend'] == label
        run('init', '-lockfile=readonly'); run('apply', '-auto-approve'); first = output(); check('one')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for resource, identifier in first['imports'].items():
            subprocess.run([terraform,'state','rm',resource], cwd=work, capture_output=True, check=True)
            run('import', resource, identifier)
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables[1] = '-var=port='+str(two); variables.append('-var=revision=two')
        run('apply','-auto-approve'); check('two')
        assert output()['imports'] == first['imports']
        process.kill(); process.wait(timeout=15); emulator(*args, executable=source)
        rp.kill(); rp.wait(timeout=15)
        assert requests.get(first['endpoint'], timeout=8).status_code == 502
        _, re, _ = services('route53'); r53 = route53(re)
        variables[0] = '-var=service_endpoints='+json.dumps(services.endpoints)
        if services.cloudmap:
            cp, _, _ = services.cloudmap
            cp.kill(); cp.wait(timeout=15)
            assert requests.get(first['endpoint'], timeout=8).status_code == 502
            services('servicediscovery')
        if services.ec2:
            ep, _, _ = services.ec2
            ep.kill(); ep.wait(timeout=15)
            assert requests.get(first['endpoint'], timeout=8).status_code == 502
            services('ec2')
        check('two'); assert 'No changes' in run('plan','-detailed-exitcode')
        run('destroy','-auto-approve')
        assert client(endpoint,'apigatewayv2').get_apis()['Items'] == []
        assert cloud_client(services.endpoints['servicediscovery']).list_namespaces()['Namespaces'] == []
        assert r53.list_hosted_zones()['HostedZones'] == []
