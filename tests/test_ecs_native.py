"""Real ECS tasks, independent Logs and recovery with no Docker executable."""
import json
import os
from pathlib import Path
import socket
import subprocess
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from test_logs_cli import cli
from test_discovered_logs import services
import pytest
import requests

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires QEMU and the Debian cloud image')


def until(check, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.2)
    raise AssertionError('Native ECS operation did not finish')


def client(endpoint, service):
    return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='000000000000', aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}, connect_timeout=3, read_timeout=10))


def qmp(root, command):
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(10)
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            sock.connect(f'/proc/self/fd/{directory}/qmp.sock')
        finally:
            os.close(directory)
        stream = sock.makefile('rwb')
        assert 'QMP' in json.loads(stream.readline())
        for request in ['qmp_capabilities', command]:
            stream.write((json.dumps({'execute': request}) + '\n').encode())
            stream.flush()
            while True:
                response = json.loads(stream.readline())
                assert 'error' not in response, response
                if 'return' in response:
                    break


@pytest.fixture
def native(tmp_path, services):
    binary = os.environ['AWS_MOCK_ECS_BINARY']
    processes = []
    def launch(name, executable, *args):
        directory = tmp_path / name
        directory.mkdir(exist_ok=True)
        with (directory / 'server.log').open('a') as log:
            process = subprocess.Popen([executable, '--bind', '127.0.0.1:0', '--data', str(directory / 'state.sqlite'), '--endpoint-file', str(directory / 'endpoint.json'), *args], stdout=log, stderr=log, env={**os.environ, 'AWS_MOCK_ECS_NATIVE': 'false'})
        processes.append(process)
        def ready():
            assert process.poll() is None, (directory / 'server.log').read_text()
            try:
                value = json.loads((directory / 'endpoint.json').read_text())
                if value['pid'] == process.pid:
                    return next(iter(value['services'].values()))
            except (FileNotFoundError, json.JSONDecodeError):
                pass
        return process, until(ready, 30)
    logs = services.endpoints.get('logs')
    if logs is None:
        _, logs, _ = services('logs')
    discovery = tmp_path / 'endpoints.json'
    args = ['--ecs-native', '--docker', '/nonexistent/native-ecs-docker', '--qemu', os.environ['AWS_MOCK_QEMU'], '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'], '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'], '--service-endpoints', str(discovery)]
    def start(native_mode=True, *extra):
        return launch('ecs', binary, *[v for v in args if native_mode or v != '--ecs-native'], *extra)
    process, endpoint = start()
    root = tmp_path / 'ecs' / 'state.sqlite.ecs'
    try:
        yield process, endpoint, logs, root, start
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=20)
        # Only the VM whose private control socket this fixture created is stopped.
        try:
            qmp(root, 'quit')
        except (OSError, ValueError):
            pass


def test_http_logs_volumes_owner_recovery_and_idle_shutdown(native):
    process, endpoint, logs_endpoint, root, start = native
    api = client(endpoint, 'ecs')
    logs = client(logs_endpoint, 'logs')
    api.create_cluster(clusterName='app')
    code = r'''if ! test -f /data/value; then cat /proc/sys/kernel/random/uuid > /data/value; fi
echo native-stdout; echo native-stderr >&2
while true; do body=$(cat /data/value); printf 'HTTP/1.0 200 OK\r\nContent-Length: %s\r\n\r\n%s' "${#body}" "$body" | nc -l -p 8080 > /dev/null; done'''
    definition = api.register_task_definition(family='app', networkMode='bridge', cpu='256', memory='128', volumes=[{'name': 'data', 'dockerVolumeConfiguration': {'scope': 'shared', 'autoprovision': True, 'driver': 'local'}}], containerDefinitions=[{'name': 'web', 'image': 'docker.io/library/alpine:3.21', 'entryPoint': ['sh', '-c'], 'command': [code], 'memory': 64, 'cpu': 128, 'stopTimeout': 2, 'mountPoints': [{'sourceVolume': 'data', 'containerPath': '/data'}], 'portMappings': [{'containerPort': 8080}], 'healthCheck': {'command': ['CMD-SHELL', 'test -f /data/value'], 'interval': 5, 'timeout': 2, 'retries': 2}}])['taskDefinition']
    def state(arn, expected):
        value = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        if expected == 'RUNNING':
            assert value['lastStatus'] != 'STOPPED', value.get('stoppedReason')
        return value if value['lastStatus'] == expected else None
    def events():
        try:
            return logs.filter_log_events(logGroupName='/aws/ecs/app')['events']
        except logs.exceptions.ResourceNotFoundException:
            return []
    arn = api.run_task(cluster='app', taskDefinition=definition['taskDefinitionArn'], clientToken='native')['tasks'][0]['taskArn']
    task = until(lambda: state(arn, 'RUNNING'), 900)
    cid = task['containers'][0]['runtimeId']
    port = task['containers'][0]['networkBindings'][0]['hostPort']
    payload = requests.get(f'http://127.0.0.1:{port}', timeout=10).text
    assert len(payload.strip()) == 36
    until(lambda: len(events()) == 2)
    assert {e['message'] for e in events()} == {'native-stdout', 'native-stderr'}
    assert 'native-stderr' in cli(logs_endpoint, 'logs', 'tail', '/aws/ecs/app', '--since', '1h')
    before = events()
    until(lambda: state(arn, 'RUNNING')['healthStatus'] == 'HEALTHY')
    process.kill(); process.wait(timeout=15)
    # VM and its existing published listener survive an abrupt owner exit.
    assert requests.get(f'http://127.0.0.1:{port}', timeout=10).text == payload
    wrong, _ = start(False)
    with pytest.raises(ClientError, match='ContainerRuntimeConflict'):
        api.run_task(cluster='app', taskDefinition='app')
    assert requests.get(f'http://127.0.0.1:{port}', timeout=10).text == payload
    wrong.terminate(); wrong.wait(timeout=15)
    _, restored_endpoint = start()
    assert restored_endpoint == endpoint
    task = until(lambda: state(arn, 'RUNNING'))
    assert task['containers'][0]['runtimeId'] == cid
    assert task['containers'][0]['networkBindings'][0]['hostPort'] == port
    assert requests.get(f'http://127.0.0.1:{port}', timeout=10).text == payload
    assert events() == before
    assert api.run_task(cluster='app', taskDefinition=definition['taskDefinitionArn'], clientToken='native')['tasks'][0]['taskArn'] == arn
    api.stop_task(cluster='app', task=arn)
    stopped = until(lambda: state(arn, 'STOPPED'))
    assert stopped['containers'][0]['networkBindings'][0]['hostPort'] == port
    def down():
        try:
            with socket.create_connection(('127.0.0.1', json.loads((root / 'runtime.json').read_text())['ssh']), timeout=1):
                return False
        except OSError:
            return True
    until(down, 90)
    with pytest.raises(requests.ConnectionError):
        requests.get(f'http://127.0.0.1:{port}', timeout=2)
    # An idle shutdown retains the volume and existing image layers on the disk.
    second = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = until(lambda: state(second, 'RUNNING'), 300)
    port = task['containers'][0]['networkBindings'][0]['hostPort']
    assert requests.get(f'http://127.0.0.1:{port}', timeout=10).text == payload
    until(lambda: len(events()) == 4)
    api.stop_task(cluster='app', task=second)
    until(lambda: state(second, 'STOPPED'))
    until(down, 90)


def test_native_api_survives_idle_and_upgrades_existing_guest(emulator):
    process, endpoint, database = emulator('--ecs-native', '--docker', '/nonexistent/native-ecs-docker',
        '--qemu', os.environ['AWS_MOCK_QEMU'], '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'],
        '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'])
    root = database.with_name(database.name + '.ecs')
    api = client(endpoint, 'ecs')

    def guest(script):
        port = json.loads((root / 'runtime.json').read_text())['ssh']
        return subprocess.check_output(['ssh', '-T', '-i', 'key', '-p', str(port),
            '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '-o', 'StrictHostKeyChecking=yes',
            '-o', 'UserKnownHostsFile=known_hosts', 'root@127.0.0.1', script],
            cwd=root, text=True, stderr=subprocess.STDOUT, timeout=45)

    def idle():
        # No owner polling or API requests may keep the service alive during this interval.
        before, after = guest('systemctl show -p MainPID --value podman.service; sleep 8; '
            'systemctl show -p MainPID --value podman.service').split()
        assert before == after and int(after) > 0, (before, after)

    try:
        api.create_cluster(clusterName='idle')
        api.register_task_definition(family='idle', networkMode='bridge',
            containerDefinitions=[{'name':'worker', 'image':'docker.io/library/alpine:3.21',
                'entryPoint':['sh','-c'], 'command':['sleep 3600'], 'stopTimeout':2}])
        arn = api.run_task(cluster='idle', taskDefinition='idle')['tasks'][0]['taskArn']
        def state(expected):
            task = api.describe_tasks(cluster='idle', tasks=[arn])['tasks'][0]
            return task if task['lastStatus'] == expected else None
        original = until(lambda: state('RUNNING'), 900)['containers'][0]['runtimeId']
        process.kill(); process.wait(timeout=15)
        idle()
        # A persisted pre-upgrade VM has the ready marker but the default idle timeout.
        guest('rm /etc/systemd/system/podman.service.d/aws-emulated.conf; '
            'systemctl daemon-reload; systemctl restart podman.service')
        process, _, _ = emulator()
        until(lambda: ' --time=0 ' in guest('systemctl show -p ExecStart --value podman.service'), 90)
        assert state('RUNNING')['containers'][0]['runtimeId'] == original
        process.kill(); process.wait(timeout=15)
        idle()
        process, _, _ = emulator()
        api.stop_task(cluster='idle', task=arn)
        until(lambda: state('STOPPED'))
    finally:
        emulator.stop()
        try: qmp(root, 'quit')
        except (OSError, ValueError): pass


def test_native_resource_budgets_allow_tasks_to_exceed_declared_memory(native):
    _, endpoint, _, root, _ = native
    api = client(endpoint, 'ecs')
    api.create_cluster(clusterName='app')
    tasks = []
    # tmpfs pages count toward a container's cgroup memory limit. Every workload
    # must allocate more than either the task or container's declared budget.
    script = 'dd if=/dev/zero of=/dev/shm/payload bs=1M count=32 && touch /dev/shm/ready && sleep 300'
    for kind in ['task', 'container', 'override', 'shared']:
        container = {'name': 'worker', 'image': 'docker.io/library/alpine:3.21',
                     'entryPoint': ['sh', '-ec'], 'command': [script], 'stopTimeout': 2,
                     'healthCheck': {'command': ['CMD-SHELL', 'test -f /dev/shm/ready'], 'interval': 5, 'timeout': 2, 'retries': 2}}
        if kind != 'task':
            container.update(memory=8, memoryReservation=4, cpu=128)
        containers = [container]
        if kind == 'shared':
            containers.append({**container, 'name': 'second'})
        definition = api.register_task_definition(family=kind, networkMode='bridge', cpu='256', memory='16',
                                                  containerDefinitions=containers)['taskDefinition']
        overrides = {'containerOverrides': [{'name': 'worker', 'memory': 12, 'memoryReservation': 6, 'cpu': 64}]} if kind == 'override' else {}
        tasks.append(api.run_task(cluster='app', taskDefinition=definition['taskDefinitionArn'], overrides=overrides)['tasks'][0]['taskArn'])
    def ready():
        values = api.describe_tasks(cluster='app', tasks=tasks)['tasks']
        assert all(task['lastStatus'] != 'STOPPED' for task in values), values
        return values if all(task['lastStatus'] == 'RUNNING' and task['healthStatus'] == 'HEALTHY' for task in values) else None
    values = until(ready, 900)
    ssh = json.loads((root / 'runtime.json').read_text())['ssh']
    command = ['ssh', '-i', str(root / 'key'), '-p', str(ssh), '-o', 'BatchMode=yes',
               '-o', 'StrictHostKeyChecking=yes', '-o', 'UserKnownHostsFile=' + str(root / 'known_hosts'), 'root@127.0.0.1']
    for task in values:
        assert task['cpu'] == '256' and task['memory'] == '16'
        for container in task['containers']:
            inspected = json.loads(subprocess.check_output([*command, 'podman inspect ' + container['runtimeId']], text=True, timeout=15))[0]
            assert inspected['HostConfig']['Memory'] == 0
            assert inspected['HostConfig'].get('NanoCpus', 0) == 0
            assert inspected['HostConfig'].get('CpuQuota', 0) == 0
        api.stop_task(cluster='app', task=task['taskArn'])
    until(lambda: all(task['lastStatus'] == 'STOPPED' for task in api.describe_tasks(cluster='app', tasks=tasks)['tasks']))


def test_owner_crash_during_bootstrap_recovers_pending_task(native):
    process, endpoint, _, root, start = native
    api = client(endpoint, 'ecs')
    api.create_cluster(clusterName='app')
    api.register_task_definition(family='bootstrap', networkMode='bridge', containerDefinitions=[{'name': 'app', 'image': 'alpine:3.21', 'memory': 64, 'entryPoint': ['sh', '-c'], 'command': ['echo recovered-bootstrap; exec sleep infinity'], 'stopTimeout': 2}])
    arn = api.run_task(cluster='app', taskDefinition='bootstrap')['tasks'][0]['taskArn']
    def installing():
        try:
            return 'Unpacking ' in (root / 'install.log').read_text()
        except FileNotFoundError:
            return False
    until(installing, 300)
    process.kill(); process.wait(timeout=15)
    _, restored = start()
    assert restored == endpoint
    def state(expected):
        value = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        if expected == 'RUNNING':
            assert value['lastStatus'] != 'STOPPED', value.get('stoppedReason')
        return value if value['lastStatus'] == expected else None
    until(lambda: state('RUNNING'), 900)
    api.stop_task(cluster='app', task=arn)
    until(lambda: state('STOPPED'))


def test_transport_ports_are_reserved_before_the_first_task(native):
    _, _, _, root, _ = native
    saved = json.loads((root / 'runtime.json').read_text())
    assert not (root / 'booted').exists()
    for name in ['ssh', 'seed']:
        with socket.socket() as contender:
            with pytest.raises(OSError):
                contender.bind(('127.0.0.1', saved[name]))


def test_host_bind_mounts_permissions_owner_restart_and_vm_reboot(native):
    from test_ecs_native_network import podman
    process, endpoint, _, root, start = native
    api = client(endpoint, 'ecs'); api.create_cluster(clusterName='app')
    tasks = []
    def state(arn, status):
        task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        if status == 'RUNNING': assert task['lastStatus'] != 'STOPPED', task.get('stoppedReason')
        return task if task['lastStatus'] == status else None
    def run(index, readonly):
        path = '/var/lib/aws-emulated-host-bind' + ['', ',comma', ':colon'][index]
        definition = api.register_task_definition(family=f'host-{index}', networkMode='bridge', volumes=[{'name': 'data', 'host': {'sourcePath': path}}], containerDefinitions=[{'name': 'app', 'image': 'docker.io/library/alpine:3.21', 'memory': 64, 'entryPoint': ['sh', '-c'], 'command': ['exec sleep infinity'], 'stopTimeout': 1, 'mountPoints': [{'sourceVolume': 'data', 'containerPath': '/data', 'readOnly': readonly}]}])['taskDefinition']
        arn = api.run_task(cluster='app', taskDefinition=definition['taskDefinitionArn'])['tasks'][0]['taskArn']
        task = until(lambda: state(arn, 'RUNNING'), 900)
        return arn, task['containers'][0]['runtimeId'], path
    for index in range(3):
        if index == 2:
            # Structured bind mounts support colons in an existing host path.
            podman(root, 'run', '--rm', '--mount', 'type=bind,source=/var/lib,target=/host', '--entrypoint', 'mkdir', 'docker.io/library/alpine:3.21', '/host/aws-emulated-host-bind:colon')
        arn, cid, path = run(index, False)
        podman(root, 'exec', cid, 'sh', '-c', f'echo retained-{index} > /data/value')
        actual = json.loads(podman(root, 'inspect', cid))[0]['Mounts']
        assert any(m['Source'] == path and m['Destination'] == '/data' and m['RW'] for m in actual)
        tasks.append((arn, cid, path))
    process.kill(); process.wait(timeout=15)
    _, restored = start(); assert restored == endpoint
    for index, (arn, cid, _) in enumerate(tasks):
        assert until(lambda: state(arn, 'RUNNING'))['containers'][0]['runtimeId'] == cid
        assert podman(root, 'exec', cid, 'cat', '/data/value').strip() == f'retained-{index}'
        api.stop_task(cluster='app', task=arn)
    for arn, _, _ in tasks: until(lambda: state(arn, 'STOPPED'))
    until(lambda: (root/'stopping').exists())
    # Host files live on the VM's persistent disk and survive idle VM shutdown.
    tasks = []
    for index in range(3):
        arn, cid, path = run(index, True)
        assert podman(root, 'exec', cid, 'cat', '/data/value').strip() == f'retained-{index}'
        with pytest.raises(subprocess.CalledProcessError):
            podman(root, 'exec', cid, 'touch', '/data/forbidden')
        actual = json.loads(podman(root, 'inspect', cid))[0]['Mounts']
        assert any(m['Source'] == path and m['Destination'] == '/data' and not m['RW'] for m in actual)
        tasks.append(arn)
    for arn in tasks: api.stop_task(cluster='app', task=arn)
    for arn in tasks: until(lambda: state(arn, 'STOPPED'))
    until(lambda: (root/'stopping').exists())


@pytest.mark.parametrize('tls', [False, True])
def test_shared_task_budget_init_secrets_and_ecs_relative_credentials(emulator, tls):
    """A normal init/runtime task runs without duplicating its task-wide limits."""
    import re
    from test_ecs_credentials import stored, endpoint_credentials

    arguments = [
        '--ecs-native', '--docker', '/nonexistent/native-ecs-docker',
        '--qemu', os.environ['AWS_MOCK_QEMU'], '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'],
        '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'],
    ]
    process, endpoint, database = emulator(*arguments)
    if tls:
        process.terminate(); process.wait(timeout=20)
        process, endpoint, database = emulator(*arguments, '--tls', '--endpoint', endpoint.replace('http:', 'https:'))
    root = database.with_suffix(database.suffix + '.ecs')
    ecs, iam, secrets = (client(endpoint, name) for name in ('ecs', 'iam', 'secretsmanager'))
    ecs.create_cluster(clusterName='app')
    trust = json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'Service': 'ecs-tasks.amazonaws.com'}, 'Action': 'sts:AssumeRole'}]})
    role = iam.create_role(RoleName='local-task', AssumeRolePolicyDocument=trust)['Role']['Arn']
    secret = secrets.create_secret(Name='configuration', SecretString='local-config-value')['ARN']
    iam.put_role_policy(RoleName='local-task', PolicyName='read-config', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': 'secretsmanager:GetSecretValue', 'Resource': secret}]}))
    image = 'docker.io/library/alpine:3.21'
    script = r'''set -eu
test "$(cat /run/config/value)" = local-config-value
test -z "${AWS_CONTAINER_AUTHORIZATION_TOKEN:-}"
case "$AWS_CONTAINER_CREDENTIALS_RELATIVE_URI" in /v2/credentials/*) ;; *) exit 1;; esac
wget -qO /run/config/credentials "http://169.254.170.2$AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
while true; do body=$(cat /run/config/credentials); printf 'HTTP/1.0 200 OK\r\nContent-Length: %s\r\n\r\n%s' "${#body}" "$body" | nc -l -p 8080 > /dev/null; done'''
    definition = ecs.register_task_definition(
        family='configured', networkMode='bridge', cpu='1024', memory='2048',
        taskRoleArn=role, executionRoleArn=role, volumes=[{'name': 'configuration'}],
        containerDefinitions=[
            {'name': 'configuration', 'image': image, 'essential': False, 'readonlyRootFilesystem': True,
             'entryPoint': ['sh', '-ec'], 'command': ['printf %s "$CONFIGURATION" > /run/config/value'],
             'secrets': [{'name': 'CONFIGURATION', 'valueFrom': secret}],
             'mountPoints': [{'sourceVolume': 'configuration', 'containerPath': '/run/config'}]},
            {'name': 'runtime', 'image': image, 'readonlyRootFilesystem': True, 'stopTimeout': 2,
             'entryPoint': ['sh', '-ec'], 'command': [script],
             'dependsOn': [{'containerName': 'configuration', 'condition': 'SUCCESS'}],
             'mountPoints': [{'sourceVolume': 'configuration', 'containerPath': '/run/config'}],
             'portMappings': [{'containerPort': 8080}]},
        ],
    )['taskDefinition']
    try:
        arn = ecs.run_task(cluster='app', taskDefinition=definition['taskDefinitionArn'])['tasks'][0]['taskArn']
        def task_state(status):
            task = ecs.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
            if status == 'RUNNING':
                assert task['lastStatus'] != 'STOPPED', task
            return task if task['lastStatus'] == status else None
        task = until(lambda: task_state('RUNNING'), 900)
        runtime = next(c for c in task['containers'] if c['name'] == 'runtime')
        port = runtime['networkBindings'][0]['hostPort']
        def ready():
            task_state('RUNNING')
            try:
                return requests.get(f'http://127.0.0.1:{port}', timeout=10).json()
            except requests.RequestException:
                return None
        response = until(ready)
        assert response['RoleArn'] == role and response['AccessKeyId'].startswith('ASIA')
        credentials = stored(database, arn)
        path = '/v2/credentials/' + credentials['id'] + '-' + credentials['token']
        assert re.fullmatch(r'/v2/credentials/[a-zA-Z0-9-]+', path)
        assert requests.get(endpoint + path, timeout=5).json() == response
        assert endpoint_credentials(endpoint, credentials).json() == response
        assert requests.get(endpoint + '/v2/credentials/' + credentials['id'], timeout=5).status_code == 403
        assert requests.get(endpoint + path[:-1] + ('0' if path[-1] != '0' else '1'), timeout=5).status_code == 403
        assert requests.post(endpoint + path, timeout=5).status_code == 400
        # Inspect the real engine config: no per-container copy of the shared budget.
        ssh = json.loads((root / 'runtime.json').read_text())['ssh']
        command = ['ssh', '-i', str(root / 'key'), '-p', str(ssh), '-o', 'BatchMode=yes',
                   '-o', 'StrictHostKeyChecking=yes', '-o', 'UserKnownHostsFile=' + str(root / 'known_hosts'), 'root@127.0.0.1']
        if tls:
            import shlex
            from urllib.parse import urlparse
            ca = requests.get(endpoint + '/_aws/ca.pem', timeout=5).text
            secure = f"https://10.0.2.2:{urlparse(endpoint).port}/health"
            probe = "import ssl,sys,urllib.request; print(urllib.request.urlopen(sys.argv[1],context=ssl.create_default_context(cadata=sys.stdin.read()),timeout=5).read().decode())"
            health = subprocess.check_output([*command, shlex.join(['python3', '-c', probe, secure])], input=ca, text=True, timeout=15)
            assert json.loads(health)['services']['ecs'] == 'running'
        native = json.loads(subprocess.check_output([*command, 'podman inspect ' + runtime['runtimeId']], text=True))[0]
        assert native['HostConfig']['Memory'] == 0
        assert native['HostConfig'].get('NanoCpus', 0) == 0
        assert not any(v.startswith('AWS_CONTAINER_AUTHORIZATION_TOKEN=') for v in native['Config']['Env'])
        ecs.stop_task(cluster='app', task=arn)
        until(lambda: task_state('STOPPED'))
        assert requests.get(endpoint + path, timeout=5).status_code == 403
        assert endpoint_credentials(endpoint, credentials).status_code == 403
    finally:
        process.terminate(); process.wait(timeout=20)
        try:
            qmp(root, 'quit')
        except (OSError, ValueError):
            pass


def test_container_build_uses_real_dockerfile_and_ignore_semantics(emulator, tmp_path):
    """The same engine builds multi-stage contexts and runs their ECS tasks."""
    binary = os.environ['AWS_MOCK_BINARY']
    process, endpoint, database = emulator(
        '--ecs-native', '--docker', '/nonexistent/native-ecs-docker',
        '--qemu', os.environ['AWS_MOCK_QEMU'], '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'],
        '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'],
    )
    root = database.with_suffix(database.suffix + '.ecs')
    context = tmp_path / 'context'; context.mkdir()
    (context / '.dockerignore').write_text('private\n*.ignored\n')
    (context / 'private').write_text('must-not-enter-image')
    (context / 'input.txt').write_text('payload')
    (context / 'Dockerfile').write_text('''FROM docker.io/library/alpine:3.21 AS builder
ARG PREFIX=default
WORKDIR /build
COPY . .
RUN test ! -e private && printf '%s:' "$PREFIX" > result && cat input.txt >> result
FROM docker.io/library/alpine:3.21
COPY --from=builder --chown=1000:1000 /build/result /result
ENV SSL_CERT_FILE=/application.pem
USER 1000:1000
ENTRYPOINT ["sh", "-ec"]
''')
    # Write JSON argv separately so the Dockerfile contains exact JSON escapes.
    with (context / 'Dockerfile').open('a') as output:
        output.write('CMD ' + json.dumps(['test "$(cat /result)" = built:payload']) + '\n')
    def podman(*arguments, success=True):
        completed = subprocess.run([binary, 'container', '--endpoint', endpoint, '--', *arguments],
            text=True, capture_output=True, timeout=900)
        if success: assert completed.returncode == 0, completed.stdout + completed.stderr
        else: assert completed.returncode != 0, completed.stdout
        return completed
    try:
        image = 'localhost/configured:local'
        podman('build', '--build-arg', 'PREFIX=built', '-t', image, str(context))
        ecr = client(endpoint, 'ecr')
        repository = ecr.create_repository(repositoryName='built')['repository']['repositoryUri']
        digest = podman('publish', image, repository + ':local').stdout.strip()
        assert digest == ecr.describe_images(repositoryName='built', imageIds=[{'imageTag': 'local'}])['imageDetails'][0]['imageDigest']
        assert digest.startswith('sha256:') and len(digest) == 71
        inspect = json.loads(podman('image', 'inspect', image).stdout)[0]
        assert inspect['Config']['User'] == '1000:1000'
        podman('run', '--rm', image)
        (context / 'Dockerfile').write_text('FROM docker.io/library/alpine:3.21\nNOT_A_DOCKERFILE_INSTRUCTION nope\n')
        assert 'NOT_A_DOCKERFILE_INSTRUCTION' in podman('build', str(context), success=False).stderr.upper()
        ecs = client(endpoint, 'ecs'); ecs.create_cluster(clusterName='app')
        ecs.register_task_definition(family='built', networkMode='none', containerDefinitions=[{'name':'runtime','image':repository+'@'+digest,'memory':64,
            'command':['test "$(cat /result)" = built:payload && test "$SSL_CERT_FILE" = /application.pem && test -f "$SSL_CERT_FILE"']}])
        arn = ecs.run_task(cluster='app', taskDefinition='built')['tasks'][0]['taskArn']
        def stopped():
            task = ecs.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
            return task if task['lastStatus'] == 'STOPPED' else None
        task = until(stopped)
        assert task['containers'][0]['exitCode'] == 0, task
        # Task trust modifies only the container layer, including when the image
        # defines a custom CA path. Ordinary runs of the image remain unchanged.
        podman('run', '--rm', image, 'test ! -e /application.pem && test ! -e /etc/aws-emulated/ca.pem')
        # Interrupting setup must also drain a standalone bootstrap task.
        ecs.register_task_definition(family='bootstrap', networkMode='none', containerDefinitions=[{
            'name':'bootstrap', 'image':repository+'@'+digest, 'memory':64,
            'entryPoint':['sh','-c'], 'command':['sleep 120']}])
        bootstrap = ecs.run_task(cluster='app', taskDefinition='bootstrap')['tasks'][0]['taskArn']
        until(lambda: ecs.describe_tasks(cluster='app', tasks=[bootstrap])['tasks'][0]['lastStatus'] == 'RUNNING')
        stopped = subprocess.run([binary, 'ecs', '--endpoint', endpoint, 'stop', '--cluster', 'app', '--all'],
            text=True, capture_output=True, timeout=180)
        assert stopped.returncode == 0, stopped.stdout + stopped.stderr
        assert ecs.describe_tasks(cluster='app', tasks=[bootstrap])['tasks'][0]['lastStatus'] == 'STOPPED'

        process.terminate(); assert process.wait(timeout=20) == 0
        port = json.loads((root / 'runtime.json').read_text())['ssh']
        with pytest.raises(OSError):
            socket.create_connection(('127.0.0.1', port), timeout=1)
    finally:
        process.terminate(); process.wait(timeout=20)
        try: qmp(root, 'quit')
        except (OSError, ValueError): pass
