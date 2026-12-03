import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigatewayv2_runtime import backend
from test_lambda_runtime import deployment
from test_sns import client
from test_discovered_logs import services

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires a native Lambda runtime')


@pytest.mark.parametrize('provider_version',['6.70.0','6.74.0','5.100.0'])
@pytest.mark.parametrize('independent_gateway',[False,True])
def test_terraform_request_authorizer_import_update_restart_and_destroy(emulator, services, tmp_path, provider_version, independent_gateway, backend):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    combined=os.environ.get('AWS_MOCK_HTTP_COMBINED_BINARY')
    if independent_gateway:
        owners={service:services(service)[0] for service in ['iam','sts','lambda','apigatewayv2']}
        endpoint=services.endpoints['apigatewayv2'];lambda_endpoint=services.endpoints['lambda']
        def restart():
            for service,child in owners.items():
                child.kill();child.wait(timeout=10);services(service)
    else:
        process,endpoint,_=emulator(executable=combined);lambda_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=10);emulator(executable=combined)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/apigatewayv2-request-authorizer', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    (work/'function.zip').write_bytes(deployment('def handler(event,context):\n return {"isAuthorized":event["headers"]["authorization"]=="allowed", "context":{"developer":True}}\n'))
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else [])); variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend]
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('apply', '-auto-approve', *variables)
    output = {key: value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    url = output['endpoint'] + '/orders'
    assert requests.get(url, timeout=5).status_code == 401
    assert requests.get(url, headers={'Authorization':'denied'}, timeout=40).status_code == 403
    assert requests.get(url, headers={'Authorization':'allowed'}, timeout=40).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    subprocess.run([terraform,'state','rm','aws_apigatewayv2_authorizer.auth'],cwd=work,capture_output=True,check=True,timeout=30)
    imported = subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_apigatewayv2_authorizer.auth',output['api']+'/'+output['authorizer']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=ttl=0']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    restart()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert requests.get(url, headers={'Authorization':'allowed'}, timeout=40).status_code == 201
    run('destroy','-auto-approve',*variables)
    assert client(endpoint,'apigatewayv2').get_apis()['Items'] == []
    assert client(lambda_endpoint,'lambda').list_functions()['Functions'] == []
