import json
import os
from pathlib import Path
import shutil
import subprocess

from test_ses import client, inbox
from test_rds import error


def test_terraform_ses_sdk_versions_import_update_restart_and_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_SES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint); v2 = client(endpoint, 'sesv2')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ses', work)
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def send(name):
        return v2.send_email(FromEmailAddress='sender@app.example.test', Destination={'ToAddresses': ['reader@example.org']}, Content={'Template': {'TemplateName': 'app-welcome', 'TemplateData': json.dumps({'name': name})}})['MessageId']
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    tokens = api.get_identity_dkim_attributes(Identities=['app.example.test'])['DkimAttributes']['app.example.test']['DkimTokens']
    assert len(tokens) == 3
    first = send('first')
    assert inbox(endpoint, id=first)[0]['Subject'] == 'Welcome one first'
    for address, identity in [('aws_ses_domain_identity.app', 'app.example.test'), ('aws_ses_domain_dkim.app', 'app.example.test'), ('aws_ses_domain_mail_from.app', 'app.example.test'), ('aws_ses_configuration_set.app', 'app-mail'), ('aws_ses_template.welcome', 'app-welcome'), ('aws_sesv2_email_identity.sender', 'sender@app.example.test')]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, address, identity], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=revision=two', '-var=sending_enabled=false']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    error('SendingPausedException', send, name='paused')
    variables += ['-var=attach_configuration=false']
    run('apply', '-auto-approve', *variables)
    second = send('second')
    assert inbox(endpoint, id=second)[0]['Subject'] == 'Welcome two second'
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert api.get_identity_dkim_attributes(Identities=['app.example.test'])['DkimAttributes']['app.example.test']['DkimTokens'] == tokens
    assert [r['Id'] for r in inbox(endpoint)] == [first, second]
    run('destroy', '-auto-approve', *variables)
    assert not api.list_identities()['Identities']
    assert not v2.list_configuration_sets()['ConfigurationSets']
    assert not v2.list_email_templates()['TemplatesMetadata']
    assert [r['Id'] for r in inbox(endpoint)] == [first, second]
