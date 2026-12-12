"""The ordinary Podman client builds and publishes to the native owner's TLS registry."""
import base64
import json
import os
import selectors
import subprocess
import time

import boto3
import pytest
import requests

from test_ecs_native import qmp, until

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native ECS and a Podman client')


def test_native_ssh_reuses_one_connection_above_ten_sessions_and_upgrades_existing_guests(emulator):
    process,endpoint,database=emulator('--ecs-native','--qemu',os.environ['AWS_MOCK_QEMU'],
        '--qemu-img',os.environ['AWS_MOCK_QEMU_IMG'],'--ecs-image',os.environ['AWS_MOCK_ECS_IMAGE'])
    root=database.with_suffix(database.suffix+'.ecs')
    def ready():
        response=requests.post(endpoint+'/_aws/ecs/engine',timeout=30)
        return response.status_code==200 and response.json().get('socket')
    def command(*args):
        port=str(json.loads((root/'runtime.json').read_text())['ssh'])
        return ['ssh','-T','-p',port,'-i','key','-o','BatchMode=yes','-o','UserKnownHostsFile=known_hosts',
            '-o','ControlMaster=auto','-o','ControlPersist=10','-S','./control',*args,'root@127.0.0.1']
    def capacity():
        children=[]
        try:
            for _ in range(16):
                children.append(subprocess.Popen(command()+['printf "%s\\n" "$SSH_CONNECTION"; read -r done'],
                    cwd=root,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True))
            connections=[];deadline=time.monotonic()+30
            with selectors.DefaultSelector() as selector:
                for child in children:selector.register(child.stdout,selectors.EVENT_READ)
                while selector.get_map() and time.monotonic()<deadline:
                    for key,_ in selector.select(max(0,deadline-time.monotonic())):
                        connections.append(key.fileobj.readline().strip());selector.unregister(key.fileobj)
            assert len(connections)==16 and all(connections) and len(set(connections))==1,connections
        finally:
            for child in children:
                try:child.stdin.write('done\n');child.stdin.close()
                except BrokenPipeError:pass
            results=[(child.wait(timeout=30),child.stderr.read()) for child in children]
            assert all(code==0 for code,_ in results),results
    try:
        until(ready,600);capacity()
        # Simulate a guest bootstrapped before the session-capacity fix, including
        # an SSH master established with the old ten-session configuration.
        subprocess.run(command()+['rm /etc/ssh/sshd_config.d/00-aws-emulated.conf; systemctl reload ssh'],cwd=root,check=True,timeout=30)
        subprocess.run(command('-O','stop'),cwd=root,check=True,timeout=30,capture_output=True)
        until(lambda:subprocess.run(command()+['true'],cwd=root,timeout=10,capture_output=True).returncode==0,30)
        process.terminate();assert process.wait(timeout=30)==0
        process,_,_=emulator();until(ready,600);capacity()
    finally:
        process.terminate();process.wait(timeout=30)
        try:qmp(root,'quit')
        except (OSError,ValueError):pass


def test_build_and_publish_with_verified_registry_tls(emulator, tmp_path):
    process, endpoint, database = emulator('--ecs-native', '--qemu', os.environ['AWS_MOCK_QEMU'],
        '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'], '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'])
    root = database.with_suffix(database.suffix + '.ecs')
    ca = tmp_path / 'ca.pem'
    ca.write_text(requests.get(endpoint + '/_aws/ca.pem', timeout=5).text)
    endpoint = endpoint.replace('http:', 'https:')
    ecr = boto3.client('ecr', endpoint_url=endpoint, verify=str(ca), region_name='us-east-1',
        aws_access_key_id='000000000000', aws_secret_access_key='test')
    repository = ecr.create_repository(repositoryName='native-build', imageTagMutability='IMMUTABLE')['repository']['repositoryUri']
    token = base64.b64decode(ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']).decode()
    context = tmp_path / 'context'
    context.mkdir()
    (context / 'Dockerfile').write_text('''FROM docker.io/library/python:3.13-alpine AS prepare
ARG GREETING
COPY . /input/
RUN test ! -e /input/ignored && printf '%s' "$GREETING" > /message
FROM docker.io/library/python:3.13-alpine
COPY --from=prepare /message /message
ENTRYPOINT ["cat", "/message"]
''')
    (context / '.dockerignore').write_text('ignored\n')
    (context / 'ignored').write_text('must not enter the build context')
    def container(*args, check=True):
        result = subprocess.run([os.environ['AWS_MOCK_BINARY'], 'container', '--endpoint', endpoint,
            '--ca-bundle', str(ca), *args], text=True, capture_output=True, timeout=900)
        if check: assert result.returncode == 0, result.stdout + result.stderr
        return result
    try:
        container('build', '--build-arg', 'GREETING=native-build-verified', '-t', 'localhost/native-build:local', str(context))
        assert container('run', '--rm', 'localhost/native-build:local').stdout.strip() == 'native-build-verified'
        # No --tls-verify=false or insecure registry configuration is necessary.
        container('push', '--creds', token, 'localhost/native-build:local', repository + ':release')
        image = ecr.describe_images(repositoryName='native-build')['imageDetails'][0]
        assert image['imageTags'] == ['release'] and image['imageSizeInBytes'] > 0
        container('pull', '--creds', token, repository + '@' + image['imageDigest'])
        assert container('run', '--rm', repository + '@' + image['imageDigest']).stdout.strip() == 'native-build-verified'
        # Restarting the owner must reinstall registry trust/routing before publishing.
        process.terminate(); assert process.wait(timeout=30) == 0
        process, _, _ = emulator()
        container('push', '--creds', token, 'localhost/native-build:local', repository + ':restored')
        assert set(ecr.describe_images(repositoryName='native-build')['imageDetails'][0]['imageTags']) == {'release', 'restored'}
    finally:
        process.terminate(); process.wait(timeout=30)
        try: qmp(root, 'quit')
        except (OSError, ValueError): pass
