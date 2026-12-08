"""Use ordinary AWS configuration and remote-state references without touching source state."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

import boto3
import pytest
import requests


def runner(binary, source, data, endpoint, *arguments, module='.', overrides=None, ca=None):
    command = [str(binary), 'terraform', '--source', str(source), '--module', module,
               '--data-dir', str(data), '--endpoint', endpoint, '--account', '123456789012',
               '--terraform', shutil.which('terraform'), '--', *arguments]
    if ca:
        command[2:2] = ['--ca-bundle', str(ca)]
    if overrides:
        command[2:2] = ['--override', str(overrides)]
    return subprocess.run(command, text=True, capture_output=True, timeout=180,
                          env={**os.environ, 'AWS_ACCESS_KEY_ID': 'do-not-use',
                               'AWS_SECRET_ACCESS_KEY': 'do-not-use', 'AWS_PROFILE': 'missing-production-profile',
                               'AWS_IGNORE_CONFIGURED_ENDPOINT_URLS': 'true',
                               'AWS_ENDPOINT_URL_STS': 'https://sts.amazonaws.com',
                               'TF_CLI_ARGS_apply': '-state=forbidden.tfstate'})


@pytest.mark.parametrize('tls', [False, True])
def test_existing_configuration_aliases_modules_and_remote_state(emulator, tmp_path, tls):
    _, endpoint, _ = emulator(*(['--tls'] if tls else []))
    ca = None
    if tls:
        ca = tmp_path / 'ca.pem'
        ca.write_text(requests.get(endpoint + '/_aws/ca.pem', timeout=5).text)
        endpoint = endpoint.replace('http:', 'https:')
    binary = Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve()
    source = tmp_path / 'source'
    source.mkdir()
    for name in ['network', 'application', 'vpc']:
        (source / name).mkdir()
    (source / 'vpc/main.tf').write_text('''resource "aws_vpc" "this" { cidr_block = "10.74.0.0/19" }
output "id" { value = aws_vpc.this.id }
''')
    (source / 'network/main.tf').write_text('''terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.70.0" } }
  backend "s3" {
 bucket = "production-state"
 key = "network.tfstate"
 region = "us-east-1"
 }
}
provider "aws" {
 region = "us-east-1"
 profile = "production"
 allowed_account_ids = ["123456789012"]
}
module "network" { source = "../vpc" }
output "vpc_id" { value = module.network.id }
''')
    (source / 'application/main.tf').write_text('''terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.70.0" } }
  backend "s3" {
 bucket = "production-state"
 key = "app.tfstate"
 region = "us-east-1"
 }
}
provider "aws" {
 alias = "app"
 region = "us-east-1"
 assume_role { role_arn = "arn:aws:iam::123456789012:role/production" }
}
data "terraform_remote_state" "network" {
  backend = "s3"
  config = { bucket = "production-state", key = "network.tfstate", region = "us-east-1"
 }
}
data "aws_caller_identity" "this" { provider = aws.app }
resource "aws_security_group" "app" {
  provider = aws.app
  name = "reused-configuration"
  vpc_id = data.terraform_remote_state.network.outputs.vpc_id
}
resource "aws_s3_bucket" "app" {
  provider = aws.app
  bucket = "reused-configuration-tags"
  tags = { source = "production-config" }
}
output "account" { value = data.aws_caller_identity.this.account_id }
''')
    # Neither an initialized production backend nor its state may be copied.
    (source / 'network/.terraform').mkdir()
    (source / 'network/.terraform/terraform.tfstate').write_text('production-backend')
    (source / 'network/terraform.tfstate').write_text('production-resources')
    before = {p.relative_to(source): hashlib.sha256(p.read_bytes()).hexdigest() for p in source.rglob('*') if p.is_file()}
    data = tmp_path / 'local'
    for module in ['network', 'application', 'application']:
        result = runner(binary, source, data, endpoint, 'apply', '-auto-approve', '-no-color', module=module, ca=ca)
        assert result.returncode == 0, result.stdout + result.stderr
        assert '123456789012' in result.stdout or module == 'network'
    assert 'No changes' in result.stdout
    assert (data / 'state/production-state/network.tfstate').is_file()
    assert (data / 'state/production-state/app.tfstate').is_file()
    assert not (data / 'config/network/terraform.tfstate').exists()
    assert before == {p.relative_to(source): hashlib.sha256(p.read_bytes()).hexdigest() for p in source.rglob('*') if p.is_file()}
    ec2 = boto3.client('ec2', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='123456789012', aws_secret_access_key='test', verify=str(ca) if ca else True)
    assert any(group['GroupName'] == 'reused-configuration' for group in ec2.describe_security_groups()['SecurityGroups'])


@pytest.mark.parametrize('body, expected', [
    ('resource "aws_s3_bucket" "x" {\n provisioner "local-exec" { command = "exit 0" }\n}', 'provisioner is not supported'),
    ('data "http" "live" { url = "https://example.com" }', 'Only AWS resources'),
    ('provider "awscc" {}', 'Only the hashicorp/aws provider'),
    ('terraform {\n cloud { organization = "production" }\n}', 'cloud is not supported'),
    ('module "escape" { source = "../../outside" }', 'Local modules must stay inside'),
])
def test_rejects_unisolated_configuration_before_terraform(tmp_path, body, expected):
    binary = Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve()
    source = tmp_path / 'source'; source.mkdir()
    (source / 'main.tf').write_text(body)
    (tmp_path / 'outside').mkdir()
    result = runner(binary, source, tmp_path / 'local', 'http://127.0.0.1:1', 'apply', '-auto-approve')
    assert result.returncode != 0
    assert expected in result.stderr, result.stderr
    assert not (source / '.terraform').exists()


def test_rejects_public_endpoint_before_creating_working_copy(tmp_path):
    binary = Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve()
    source = tmp_path / 'source'; source.mkdir()
    result = runner(binary, source, tmp_path / 'local', 'https://sts.us-east-1.amazonaws.com', 'apply', '-auto-approve')
    assert result.returncode != 0
    assert 'loopback IP' in result.stderr
    assert not (tmp_path / 'local').exists()


def test_implicit_provider_and_backend_and_local_overrides(emulator, tmp_path):
    _, endpoint, _ = emulator()
    binary = Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve()
    source = tmp_path / 'source'; source.mkdir()
    (source / 'main.tf').write_text('terraform {\n  required_providers { aws = { source = "hashicorp/aws", version = "= 6.70.0" } }\n}\nresource "aws_vpc" "this" { cidr_block = "10.0.0.0/16" }\noutput "cidr" { value = aws_vpc.this.cidr_block }\n')
    overrides = tmp_path / 'override.tf'
    overrides.write_text('resource "aws_vpc" "this" { cidr_block = "10.1.0.0/16" }')
    for _ in range(2):
        result = runner(binary, source, tmp_path / 'local', endpoint, 'apply', '-auto-approve', '-no-color', overrides=overrides)
        assert result.returncode == 0, result.stdout + result.stderr
        assert '10.1.0.0/16' in result.stdout
    assert 'No changes' in result.stdout
    assert (tmp_path / 'local/state/terraform.tfstate').is_file()
    result = runner(binary, source, tmp_path / 'local', endpoint, 'output', '-json', overrides=overrides)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['cidr']['value'] == '10.1.0.0/16'
    assert not (source / 'aws_emulated_override.tf').exists()


def test_preserves_templates_heredocs_and_provider_tags(emulator, tmp_path):
    _, endpoint, _ = emulator()
    binary = Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve()
    source = tmp_path / 'source'; source.mkdir()
    (source / 'main.tf').write_text(r'''terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.70.0" } }
  backend "s3" {
    bucket = "production-state"
    key = "templates.tfstate"
  }
}
provider "aws" {
  region = "us-east-1"
  profile = "production"
  default_tags { tags = { caption = "tag \"${local.label}\"" } }
}
''')
    application = r'''# Keep application expressions and comments intact.
locals {
  label = "example"
  query = "SELECT ${local.label} FROM SCHEMA(\"Local/Metrics\")"
  task = jsonencode([{
    command = [<<-SCRIPT
      const message = "${local.label}";
      console.log({message, literal: "$${unchanged}"});
    SCRIPT
    ]
  }])
}
resource "aws_s3_bucket" "test" { bucket = "local-template-preservation" }
output "rendered" { value = { query = local.query, task = local.task, tags = aws_s3_bucket.test.tags_all } }
'''
    (source / 'application.tf').write_text(application)
    data = tmp_path / 'local'
    result = runner(binary, source, data, endpoint, 'apply', '-auto-approve', '-no-color')
    assert result.returncode == 0, result.stdout + result.stderr
    assert (data / 'config/application.tf').read_text() == application
    result = runner(binary, source, data, endpoint, 'output', '-json')
    assert result.returncode == 0, result.stdout + result.stderr
    rendered = json.loads(result.stdout)['rendered']['value']
    assert rendered['query'] == 'SELECT example FROM SCHEMA("Local/Metrics")'
    assert json.loads(rendered['task'])[0]['command'] == ['const message = "example";\nconsole.log({message, literal: "${unchanged}"});\n']
    assert rendered['tags']['caption'] == 'tag "example"'
    assert (source / 'application.tf').read_text() == application
