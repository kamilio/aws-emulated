import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import pytest
import requests
from botocore.config import Config


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_environment_endpoint_without_provider_overrides(emulator, tmp_path, name, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator('--endpoint', 'http://aws.test', executable=os.environ.get('AWS_MOCK_COMPATIBILITY_BINARY'))
    seen = set()
    # Supply local hostname routing for this subprocess without editing /etc/hosts
    # or relying on an external wildcard DNS service. AWS requests are unchanged.
    class LocalProxy(BaseHTTPRequestHandler):
        def forward(self):
            url = urlsplit(self.path)
            if url.scheme != 'http' or not (url.hostname == 'aws.test' or url.hostname.endswith('.aws.test')):
                self.send_error(502, 'Only the local emulator is reachable'); return
            seen.add((url.hostname, self.command, url.path))
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ('proxy-connection', 'connection')}
            with requests.Session() as session:
                session.trust_env = False
                response = session.request(self.command, endpoint+url.path+('?' + url.query if url.query else ''), headers=headers, data=body, timeout=30, allow_redirects=False)
            self.send_response(response.status_code)
            for key, value in response.headers.items():
                if key.lower() not in ('connection', 'content-length', 'transfer-encoding'):
                    self.send_header(key, value)
            self.send_header('Content-Length', response.headers.get('Content-Length', '0') if self.command == 'HEAD' else str(len(response.content)))
            self.end_headers()
            if self.command != 'HEAD': self.wfile.write(response.content)
        do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward
        def log_message(self, *_): pass
    proxy = ThreadingHTTPServer(('127.0.0.1', 0), LocalProxy)
    thread = threading.Thread(target=proxy.serve_forever, daemon=True); thread.start()
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/environment-endpoint', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work/'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'), work/'.terraform.lock.hcl')
    (work/'aws-config').write_text('')
    env = {k: v for k, v in os.environ.items() if not k.startswith('AWS_') and k.lower() not in ('http_proxy', 'https_proxy', 'all_proxy', 'no_proxy')}
    env.update(AWS_ENDPOINT_URL='http://aws.test', AWS_ACCESS_KEY_ID='123456789012', AWS_SECRET_ACCESS_KEY='local', AWS_CONFIG_FILE=str(work/'aws-config'), AWS_SHARED_CREDENTIALS_FILE=str(work/'aws-config'), AWS_EC2_METADATA_DISABLED='true', HTTP_PROXY=f'http://127.0.0.1:{proxy.server_port}', NO_PROXY='')
    variables = ['-var=name='+name]
    def run(*args, variables_enabled=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variables_enabled else [])], cwd=work, env=env, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work, env=env)).items()}
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='123456789012', aws_secret_access_key='local', region_name='us-east-1', config=Config(proxies={}))
    try:
        run('init', '-lockfile=readonly', variables_enabled=False)
        run('apply', '-auto-approve')
        initial = outputs()
        assert initial['account'] == '123456789012'
        assert 'No changes' in run('plan', '-detailed-exitcode')
        assert {v['Key']: v['Value'] for v in s3.get_bucket_tagging(Bucket=name)['TagSet']} == {'Environment': 'local', 'Name': 'initial', 'Remove': 'later'}
        subprocess.run([terraform, 'state', 'rm', 'aws_s3_bucket.app'], cwd=work, env=env, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_s3_bucket.app', name], cwd=work, env=env, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout+result.stderr
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=label=updated']
        run('apply', '-auto-approve')
        assert outputs() == initial
        assert {v['Key']: v['Value'] for v in s3.get_bucket_tagging(Bucket=name)['TagSet']} == {'Environment': 'local', 'Name': 'updated'}
        assert s3.get_object(Bucket=name, Key='config.txt')['Body'].read() == b'updated'
        assert 'No changes' in run('plan', '-detailed-exitcode')
        process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_COMPATIBILITY_BINARY'))
        assert 'No changes' in run('plan', '-detailed-exitcode')
        assert s3.get_object(Bucket=name, Key='config.txt')['Body'].read() == b'updated'
        run('destroy', '-auto-approve')
        assert not s3.list_buckets()['Buckets']
        if version != '5.100.0':
            assert {'GET', 'POST', 'DELETE'} <= {method for host, method, path in seen if host == '123456789012.aws.test' and path.startswith('/v20180820/tags/')}
    finally:
        proxy.shutdown(); proxy.server_close(); thread.join(timeout=5)
