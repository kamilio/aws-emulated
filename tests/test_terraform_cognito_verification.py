import html
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import requests

from test_cognito import client, failure
from test_cognito_auth import login, TEMPORARY, PASSWORD, secret_hash
from test_cognito_verification import signup, params, code
from test_ses import inbox


def test_terraform_signup_link_recovery_import_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cognito-verification', work,
                    ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint='+endpoint]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240,
            env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout

    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    output = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    api = client(endpoint, account='test')
    app = {'ClientId':output['client'], 'ClientSecret':output['client_secret']}
    invitation = inbox(endpoint)[0]
    assert invitation['Subject'] == 'Your local invitation'
    assert TEMPORARY in invitation['Body']['text_part']
    challenge = login(api, app, username='invited-developer', password=TEMPORARY)
    assert challenge['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'
    api.respond_to_auth_challenge(ClientId=app['ClientId'], ChallengeName='NEW_PASSWORD_REQUIRED',
        Session=challenge['Session'], ChallengeResponses={'USERNAME':'invited-developer',
            'NEW_PASSWORD':PASSWORD, **secret_hash(app,'invited-developer')})
    signup(api, app)
    assert inbox(endpoint)[-1]['Subject'] == 'Local signup code'
    api.confirm_sign_up(**params(app), ConfirmationCode=code(endpoint))
    tokens = login(api, app)['AuthenticationResult']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_cognito_user_pool.app',output['pool']),
                                 ('aws_ses_domain_identity.app','identity.example.test'),
                                 ('aws_ses_configuration_set.app','identity-mail')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import', resource, identifier)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables.append('-var=links=true')
    run('apply','-auto-approve')
    signup(api, app, username='link-reader', email='link-reader@example.test')
    mail = inbox(endpoint)[-1]
    assert mail['Subject'] == 'Local signup link'
    link = html.unescape(re.search(r'href="([^"]+)"',mail['Body']['html_part'])[1])
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary)
    assert requests.get(link,timeout=5).status_code == 200
    assert login(api, app, username='link-reader')['AuthenticationResult']
    api.forgot_password(**params(app))
    assert inbox(endpoint)[-1]['Subject'] == 'Local signup code'
    api.confirm_forgot_password(**params(app), ConfirmationCode=code(endpoint), Password=TEMPORARY)
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['AccessToken'])
    assert login(api, app, password=TEMPORARY)['AuthenticationResult']
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not api.list_user_pools(MaxResults=60)['UserPools']
