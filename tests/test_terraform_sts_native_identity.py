"""Terraform's token-file provider with separate native issuer, IAM, STS and SQS."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_cognito_auth import decode, login
from test_discovered_credentials import api
from test_discovered_logs import services
from test_eks import runtime, client, network, wait, kubernetes, start
from test_eks_oidc import create_account, token
from test_eks_nodegroups import eventually
from test_service_discovery import publish
from test_sts_discovered_keys import cognito
from test_sts_web_identity import setup, assume


@pytest.mark.parametrize('source', ['cognito', 'eks'])
@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_native_token_file_import_updates_outage_restart_destroy(request, services, emulator, tmp_path, source, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    if source == 'cognito':
        source_process, issuer, _, pool, app, tokens, claims = request.getfixturevalue('cognito')
        jwt = tokens['IdToken']
        audience = app['ClientId']
    else:
        source_process, endpoint, _, _ = request.getfixturevalue('runtime')
        issuer = client(endpoint)
        issuer.create_cluster(**network(endpoint))
        wait(issuer, 'ACTIVE', timeout=600)
        services.endpoints['eks'] = endpoint
        publish(tmp_path, services.endpoints)
        admin, server = kubernetes(endpoint, tmp_path)
        create_account(admin, server, 'app')
        jwt = token(admin, server)
        claims = json.loads(decode(jwt.split('.')[1]))
        audience = 'sts.amazonaws.com'
    processes = {}
    for name in ['iam', 'sts', 'sqs']: processes[name] = services(name)[0]
    endpoints = services.endpoints
    prefix = claims['iss'].split('://', 1)[1]
    iam, provider, role, _ = setup(endpoints['iam'], claims['iss'], audience=audience, conditions={
        'StringEquals': {prefix+':aud': audience, prefix+':sub': claims['sub']}})
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:*','Resource':'arn:aws:sqs:us-east-1:111222333444:terraform-web-identity'}]}))
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/sts-web-identity', work)
    main = work/'main.tf'
    main.write_text(main.read_text().replace('6.70.0', version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'), work/'.terraform.lock.hcl')
    token_file = work/'token.jwt'
    token_file.write_text(jwt)
    variables = ['-var=service_endpoints='+json.dumps(endpoints), '-var=role_arn='+role['Arn'], '-var=token_file='+str(token_file)]
    env = {k:v for k,v in os.environ.items() if not k.startswith(('AWS_', 'TF_VAR_'))}
    env.update(AWS_EC2_METADATA_DISABLED='true', AWS_ENDPOINT_URL_STS=endpoints['sts'])

    def run(*args, success=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if args[0]!='init' else [])],
                                cwd=work, env=env, capture_output=True, text=True, timeout=180)
        if success: assert result.returncode == 0, result.stdout+result.stderr
        else: assert result.returncode != 0, result.stdout+result.stderr
        return result.stdout+result.stderr

    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve')
    output = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work, env=env)).items()}
    assert output['account'] == '111222333444'
    assert output['identity'] == 'arn:aws:sts::111222333444:assumed-role/web-application/terraform-web-identity'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_sqs_queue.application'], cwd=work, env=env, capture_output=True, check=True)
    import_url = 'https://sqs.us-east-1.amazonaws.com/'+output['queue'].split('/', 3)[3]
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_sqs_queue.application', import_url],
                              cwd=work, env=env, capture_output=True, text=True, timeout=120)
    assert imported.returncode == 0, imported.stdout+imported.stderr
    run('apply', '-refresh-only', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']
    run('apply', '-auto-approve')
    credentials = assume(endpoints['sts'], role, jwt)['Credentials']
    sqs = api('sqs', endpoints['sqs'], credentials)
    assert sqs.get_queue_attributes(QueueUrl=output['queue'], AttributeNames=['VisibilityTimeout'])['Attributes']['VisibilityTimeout'] == '45'
    sqs.send_message(QueueUrl=output['queue'], MessageBody=source+' native identity')
    assert sqs.receive_message(QueueUrl=output['queue'])['Messages'][0]['Body'] == source+' native identity'
    parts = jwt.split('.')
    parts[2] = ('A' if parts[2][0]!='A' else 'B')+parts[2][1:]
    token_file.write_text('.'.join(parts))
    assert 'InvalidIdentityToken' in run('plan', success=False)
    token_file.write_text(jwt)
    source_process.kill(); source_process.wait(timeout=15)
    assert 'InternalError' in run('plan', success=False)
    # Existing sessions survive the issuer outage; new exchanges need its keys.
    assert sqs.get_queue_attributes(QueueUrl=output['queue'], AttributeNames=['QueueArn'])['Attributes']['QueueArn'].endswith(':terraform-web-identity')
    if source == 'cognito':
        services('cognito-idp')
        jwt = login(issuer, app)['AuthenticationResult']['IdToken']
    else:
        start(emulator)
        wait(issuer, 'ACTIVE', timeout=180)
        eventually(lambda: admin.get(server+'/readyz', timeout=10).status_code == 200)
        jwt = token(admin, server)
    token_file.write_text(jwt)
    for name, process in processes.items():
        process.kill(); process.wait(timeout=10); services(name)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api('sqs',endpoints['sqs'],account='111222333444').list_queues().get('QueueUrls', []) == []
    iam.delete_role_policy(RoleName=role['RoleName'],PolicyName='queue-test')
    iam.delete_role(RoleName=role['RoleName'])
    iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    if source == 'cognito': issuer.delete_user_pool(UserPoolId=pool)
    else:
        issuer.delete_cluster(name='app')
        wait(issuer, 'DELETED')
