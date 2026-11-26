import json
import os
import shutil
import sys
import uuid

import pytest

from test_ecs import client, definition
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_secrets import container, environment
from test_ssm import client as service

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


def test_api_creation_pulls_missing_image_preserves_native_config_and_keeps_secrets_out_of_argv(runtime, emulator, tmp_path):
    process, endpoint, _, owner = runtime
    process.kill(); process.wait(timeout=15)
    wrapper = tmp_path / 'docker-recording'
    record = tmp_path / 'arguments.jsonl'
    image = 'aws-emulated-test-' + uuid.uuid4().hex + ':latest'
    executable = shutil.which('docker')
    # Make a previously absent image available when the normal CLI pull path runs.
    wrapper.write_text(f'''#!{sys.executable}
import json,os,subprocess,sys
with open({str(record)!r},'a') as output:output.write(json.dumps(sys.argv[1:])+'\\n')
if sys.argv[1]=='pull':
 assert sys.argv[-1]=={image!r}
 subprocess.check_call([{executable!r},'tag',{IMAGE!r},{image!r}])
 raise SystemExit(0)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    process, _, _ = emulator('--docker', str(wrapper))
    api = client(endpoint); api.create_cluster(clusterName='app')
    sm = service(endpoint, 'secretsmanager')
    secret = 'private-value-界\nquotes=\'double"'
    reference = sm.create_secret(Name='native-config', SecretString=secret)['ARN']
    daemon = 'tcp://this-is-application-data.invalid:12345'
    daemon_reference = sm.create_secret(Name='native-daemon-variable', SecretString=daemon)['ARN']
    code = 'import time;time.sleep(120)'
    value = container({'PRIVATE': reference, 'DOCKER_HOST': daemon_reference}, image=image, entryPoint=['python3', '-u', '-c'], command=[code], user='1000', workingDirectory='/', readonlyRootFilesystem=True, memoryReservation=32, dockerLabels={'component': 'native-config'})
    definition(api, networkMode='none', runtimePlatform={'cpuArchitecture': 'X86_64', 'operatingSystemFamily': 'LINUX'}, containerDefinitions=[value])
    try:
        arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        task = wait(api, arn, 'RUNNING')
        assert environment(task, ['PRIVATE', 'DOCKER_HOST']) == {'PRIVATE': secret, 'DOCKER_HOST': daemon}
        native = json.loads(docker('inspect', task['containers'][0]['runtimeId']))[0]
        assert native['Config']['Entrypoint'] == ['python3', '-u', '-c']
        assert native['Config']['Cmd'] == [code]
        assert native['Config']['Image'] == image
        assert native['Config']['WorkingDir'] == '/' and native['Config']['User'] == '1000'
        assert native['Config']['Labels']['component'] == 'native-config'
        assert native['HostConfig']['ReadonlyRootfs'] is True
        assert native['HostConfig']['Memory'] == 64 * 1024 * 1024
        assert native['HostConfig']['MemoryReservation'] == 32 * 1024 * 1024
        calls = [json.loads(line) for line in record.read_text().splitlines()]
        assert ['pull', '--platform', 'linux/amd64', image] in calls
        assert ['system', 'dial-stdio'] in calls
        assert 'private-value' not in str(calls) and daemon not in str(calls)
        assert all('--env' not in args for args in calls)
        api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)
    finally:
        process.terminate(); process.wait(timeout=15)
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)
        if docker('images', '-q', image).strip(): docker('rmi', image)
