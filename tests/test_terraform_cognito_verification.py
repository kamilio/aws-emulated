import html
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import requests
import pytest
import sqlite3

from test_discovered_logs import services

from test_cognito import client, failure
from test_cognito_auth import login, TEMPORARY, PASSWORD, secret_hash
from test_cognito_verification import signup, params, code
from test_ses import inbox


@pytest.mark.parametrize('provider_version',['6.70.0','6.74.0','5.100.0'])
@pytest.mark.parametrize('independent',[False,True])
def test_terraform_signup_link_recovery_import_restart_destroy(emulator, services, tmp_path, provider_version, independent):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    if independent:
        owners={name:services(name) for name in ['cognito-idp','ses','sts']}
        _,endpoint,database=owners['cognito-idp'];mail_endpoint=owners['ses'][1]
        def restart():
            for name,(child,_,_) in owners.items():
                child.kill();child.wait(timeout=15);owners[name]=services(name)
    else:
        process,endpoint,database=emulator(executable=binary);mail_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=15);emulator(executable=binary)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cognito-verification', work,
                    ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables = ['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240,
            env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout

    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else []), variables=[])
    run('apply', '-auto-approve')
    output = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    api = client(endpoint, account='test')
    app = {'ClientId':output['client'], 'ClientSecret':output['client_secret']}
    invitation = inbox(mail_endpoint)[0]
    assert invitation['Subject'] == 'Your local invitation'
    assert TEMPORARY in invitation['Body']['text_part']
    challenge = login(api, app, username='invited-developer', password=TEMPORARY)
    assert challenge['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'
    api.respond_to_auth_challenge(ClientId=app['ClientId'], ChallengeName='NEW_PASSWORD_REQUIRED',
        Session=challenge['Session'], ChallengeResponses={'USERNAME':'invited-developer',
            'NEW_PASSWORD':PASSWORD, **secret_hash(app,'invited-developer')})
    signup(api, app)
    assert inbox(mail_endpoint)[-1]['Subject'] == 'Local signup code'
    api.confirm_sign_up(**params(app), ConfirmationCode=code(mail_endpoint))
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
    mail = inbox(mail_endpoint)[-1]
    assert mail['Subject'] == 'Local signup link'
    link = html.unescape(re.search(r'href="([^"]+)"',mail['Body']['html_part'])[1])
    restart()
    assert requests.get(link,timeout=5).status_code == 200
    assert login(api, app, username='link-reader')['AuthenticationResult']
    api.forgot_password(**params(app))
    assert inbox(mail_endpoint)[-1]['Subject'] == 'Local signup code'
    api.confirm_forgot_password(**params(app), ConfirmationCode=code(mail_endpoint), Password=TEMPORARY)
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['AccessToken'])
    assert login(api, app, password=TEMPORARY)['AuthenticationResult']
    assert 'No changes' in run('plan','-detailed-exitcode')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cognito_email_outbox').fetchone()[0]==0
        if independent:
            assert db.execute('SELECT remote FROM cognito_email_backends').fetchall()==[(1,)]
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ses_messages'").fetchone()
    run('destroy','-auto-approve')
    assert not api.list_user_pools(MaxResults=60)['UserPools']
