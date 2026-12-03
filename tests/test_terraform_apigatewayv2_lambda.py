import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_lambda_runtime import deployment
from test_sns import client
from test_discovered_logs import services

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires a native Lambda runtime')


@pytest.mark.parametrize('provider_version',['6.70.0','6.74.0','5.100.0'])
@pytest.mark.parametrize('independent_gateway',[False,True])
def test_terraform_gateway_lambda_alias_update_and_restart(emulator, services, tmp_path, provider_version, independent_gateway):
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
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/apigatewayv2-lambda', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    (work / 'function.zip').write_bytes(deployment('import os\ndef handler(event,context):\n return {"event":event,"version":context.function_version,"arn":context.invoked_function_arn,"environment":os.environ["ENVIRONMENT"]}\n'))
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs(): return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else [])); variables = ['-var=endpoint=' + endpoint]
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs()
    response = requests.post(first['endpoint'] + '/orders/123', json={'amount':12}, timeout=30)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['version'] == first['version'] and result['arn'] == first['alias'] and result['environment'] == 'development'
    assert result['event']['pathParameters'] == {'id':'123'}
    assert json.loads(result['event']['body']) == {'amount':12}
    assert result['event']['stageVariables'] == {'Environment':'development'}
    for resource,identifier in [('aws_apigatewayv2_integration.app',first['api']+'/'+first['integration']),('aws_apigatewayv2_route.app',first['api']+'/'+first['route']),('aws_apigatewayv2_stage.app',first['api']+'/$default')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = outputs(); assert second['version'] != first['version']
    restart()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    response = requests.post(second['endpoint'] + '/orders/456', json={'amount':15}, timeout=30)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['version'] == second['version'] and result['environment'] == 'staging'
    assert result['event']['stageVariables'] == {'Environment':'staging'}
    assert requests.get(second['endpoint'] + '/orders/456', timeout=5).status_code == 404
    run('destroy', '-auto-approve', *variables)
    assert client(endpoint, 'apigatewayv2').get_apis()['Items'] == []
    assert client(lambda_endpoint, 'lambda').list_functions()['Functions'] == []
