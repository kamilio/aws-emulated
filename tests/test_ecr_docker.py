import base64
import os
import subprocess
import uuid

import pytest
from test_ecr import client, fails

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECR') != '1', reason='Set AWS_MOCK_TEST_ECR=1 with a reachable Docker daemon and cached alpine/socat:1.8.0.3')


def test_docker_build_push_pull_run_and_restart(emulator, tmp_path):
    _, endpoint, _ = emulator(bind='0.0.0.0')
    port = endpoint.rsplit(':', 1)[1]
    endpoint = 'http://127.0.0.1:' + port
    api = client(endpoint)
    name = 'docker-' + uuid.uuid4().hex[:12]
    uri = api.create_repository(repositoryName=name, imageTagMutability='IMMUTABLE')['repository']['repositoryUri']
    tag = uri + ':release'
    changed = uri + ':changed'
    helper = None
    config = tmp_path / 'docker-config'
    config.mkdir()
    env = {**os.environ, 'DOCKER_CONFIG': str(config), 'DOCKER_BUILDKIT': '0'}
    def docker(*args, input=None, check=True):
        result = subprocess.run(['docker', *args], input=input, text=True, capture_output=True, env=env, timeout=180)
        if check: assert result.returncode == 0, result.stdout + result.stderr
        return result
    try:
        host = os.environ.get('AWS_MOCK_TEST_ECR_HOST', '10.0.2.2')
        helper = docker('run', '-d', '--network', 'host', '--label', 'aws-emulated.test.ecr='+name,
                        'alpine/socat:1.8.0.3', f'TCP-LISTEN:{port},fork,reuseaddr', f'TCP:{host}:{port}').stdout.strip()
        token = api.get_authorization_token()['authorizationData'][0]['authorizationToken']
        password = base64.b64decode(token).decode().split(':', 1)[1]
        docker('login', '127.0.0.1:'+port, '--username', 'AWS', '--password-stdin', input=password)
        build = tmp_path / 'build'
        build.mkdir()
        (build/'Dockerfile').write_text('FROM alpine/socat:1.8.0.3\nRUN echo original > /message\nENTRYPOINT ["/bin/cat"]\nCMD ["/message"]\n')
        docker('build', '--pull=false', '-t', tag, str(build))
        docker('push', tag)
        image = api.describe_images(repositoryName=name)['imageDetails'][0]
        assert image['imageTags'] == ['release'] and image['imageSizeInBytes'] > 0
        emulator.stop()
        emulator()
        docker('image', 'rm', tag)
        docker('pull', tag)
        assert docker('run', '--rm', tag).stdout.strip() == 'original'
        digest_tag = uri + '@' + image['imageDigest']
        docker('pull', digest_tag)
        assert docker('run', '--rm', digest_tag).stdout.strip() == 'original'
        (build/'Dockerfile').write_text('FROM alpine/socat:1.8.0.3\nRUN echo changed > /message\nENTRYPOINT ["/bin/cat"]\nCMD ["/message"]\n')
        docker('build', '--pull=false', '-t', changed, str(build))
        docker('tag', changed, tag)
        assert docker('push', tag, check=False).returncode != 0
        assert api.describe_images(repositoryName=name)['imageDetails'][0]['imageDigest'] == image['imageDigest']
        fails('RepositoryNotEmptyException', api.delete_repository, repositoryName=name)
        api.delete_repository(repositoryName=name, force=True)
        assert docker('pull', tag, check=False).returncode != 0
    finally:
        emulator.stop()
        if helper: docker('rm', '-f', helper)
        docker('image', 'rm', '-f', tag, changed, check=False)
        if 'digest_tag' in locals(): docker('image', 'rm', digest_tag, check=False)
