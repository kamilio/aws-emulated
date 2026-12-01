"""Native EC2 console output delivered through the CloudWatch Logs API."""
import os
import sqlite3
import sys
import time

import pytest
from botocore.exceptions import ClientError

from test_instances import AMI, ec2_client, vm_tools
from test_logs import client as logs_client
from test_logs_cli import cli


def start(emulator, vm_tools, binary=None):
    qemu, qemu_img, image = vm_tools
    return emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}',
                    executable=binary or os.environ.get('AWS_MOCK_EC2_BINARY'))


def records(api, group):
    try:
        return [event for page in api.get_paginator('filter_log_events').paginate(logGroupName=group)
                for event in page['events']]
    except ClientError as error:
        if error.response['Error']['Code'] == 'ResourceNotFoundException':
            return []
        raise


def until(check, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.1)
    raise AssertionError('Expected console output was not delivered')


def marker(api, group, text):
    return until(lambda: [event for event in records(api, group) if text in event['message']])


def launch(api):
    return api.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
        UserData='#!/bin/sh\necho native-guest-stdout\necho native-guest-stderr >&2\n')['Instances'][0]['InstanceId']


def test_native_console_default_capture_cli_restart_stop_and_termination(emulator, vm_tools):
    process, endpoint, database = start(emulator, vm_tools)
    api = ec2_client(endpoint); logs = logs_client(endpoint)
    instance = launch(api); group = '/aws/ec2/' + instance
    first = marker(logs, group, 'native-guest-stdout')
    assert len(first) == 1
    assert len(marker(logs, group, 'native-guest-stderr')) == 1
    assert 'native-guest-stdout' in cli(endpoint, 'logs', 'tail', group, '--since', '1h')
    assert 'native-guest-stdout' in api.get_console_output(InstanceId=instance)['Output']
    assert logs_client(endpoint, account='111122223333').describe_log_groups()['logGroups'] == []
    assert logs_client(endpoint, region='us-west-2').describe_log_groups()['logGroups'] == []
    path = database.with_suffix('.ec2') / instance / 'console.log'
    # A committed line must not be replayed when QEMU starts a second boot.
    process.kill(); process.wait(timeout=15)
    with path.open('ab') as output: output.write(b'pending-across-emulator-crash\n')
    start(emulator, vm_tools)
    assert marker(logs, group, 'native-guest-stdout') == first
    assert len(marker(logs, group, 'pending-across-emulator-crash')) == 1
    assert 'pending-across-emulator-crash' in api.get_console_output(InstanceId=instance)['Output']
    api.stop_instances(InstanceIds=[instance], Force=True)
    with path.open('ab') as output: output.write(b'final-stopped-line')
    assert len(marker(logs, group, 'final-stopped-line')) == 1
    api.start_instances(InstanceIds=[instance])
    assert marker(logs, group, 'native-guest-stdout') == first
    # A failed checkpoint rolls back events and leaves the file available to retry.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_console_checkpoint BEFORE UPDATE ON ec2_log_sources BEGIN SELECT RAISE(ABORT,'injected console checkpoint failure'); END")
    with path.open('ab') as output: output.write(b'\npending-at-termination\n')
    api.terminate_instances(InstanceIds=[instance])
    time.sleep(1.2)
    assert not [event for event in records(logs, group) if event['message'] == 'pending-at-termination']
    assert not path.exists()
    assert (database.with_suffix('.ec2-logs') / (instance + '.log')).exists()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT finished FROM ec2_log_sources WHERE instance=?', [instance]).fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_console_checkpoint')
    assert len(marker(logs, group, 'pending-at-termination')) == 1
    assert marker(logs, group, 'native-guest-stdout') == first
    def finished():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT finished FROM ec2_log_sources WHERE instance=?', [instance]).fetchone()[0] == 1
    until(finished)
    assert api.describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'


def test_console_long_lines_rotation_partial_unicode_and_group_recreation(emulator, vm_tools):
    _, endpoint, database = start(emulator, vm_tools)
    api = ec2_client(endpoint); logs = logs_client(endpoint)
    instance = launch(api); group = '/aws/ec2/' + instance
    marker(logs, group, 'native-guest-stdout')
    path = database.with_suffix('.ec2') / instance / 'console.log'
    # Pause the guest while exercising file boundaries so boot output cannot split the test line.
    with sqlite3.connect(database) as db:
        attrs = db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?", [instance]).fetchone()[0]
    # QMP pause freezes the guest while leaving its state running to retain partial lines.
    import json, socket
    port = json.loads(attrs)['qmpPort']
    def qmp(action):
        with socket.create_connection(('127.0.0.1', port), timeout=5) as connection:
            stream = connection.makefile('rwb'); stream.readline()
            for command in ['qmp_capabilities', action]:
                stream.write(json.dumps({'execute': command}).encode()+b'\n'); stream.flush()
                while True:
                    response=json.loads(stream.readline())
                    if 'return' in response:break
                    assert 'error' not in response,response
    qmp('stop')
    paused = True
    try:
        with path.open('ab') as output: output.write(b'partial-unicode: \xce')
        time.sleep(1.2)
        assert not [event for event in records(logs, group) if 'partial-unicode:' in event['message']]
        with path.open('ab') as output: output.write(b'\xbb\n')
        assert marker(logs, group, 'partial-unicode:')[0]['message'] == 'partial-unicode: λ'
        with path.open('ab') as output: output.write(b'x' * (256*1024-1) + 'λ tail\n'.encode())
        assert marker(logs, group, 'λ tail')[0]['message'] == 'λ tail'
        assert len([event for event in records(logs, group) if event['message'] == 'x' * (256*1024-1)]) == 1
        qmp('cont'); paused = False
        api.stop_instances(InstanceIds=[instance], Force=True)
        path.rename(path.with_name('old-console.log')); path.write_bytes(b'new-console-file\n')
        assert len(marker(logs, group, 'new-console-file')) == 1
        path.write_bytes(b'short\n')
        assert len(until(lambda: [event for event in records(logs, group) if event['message'] == 'short'])) == 1
        logs.delete_log_group(logGroupName=group)
        with path.open('ab') as output: output.write(b'after-group-recreation\n')
        assert len(marker(logs, group, 'after-group-recreation')) == 1
        assert not [event for event in records(logs, group) if event['message'] == 'short']
    finally:
        if paused:qmp('cont')
        api.terminate_instances(InstanceIds=[instance])


def test_ec2_console_survives_temporarily_removing_logs_module(emulator, vm_tools):
    binary = os.environ.get('AWS_MOCK_EC2_NO_LOGS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_EC2_NO_LOGS_BINARY to a cli,ec2 build')
    process, endpoint, database = start(emulator, vm_tools)
    api = ec2_client(endpoint); logs = logs_client(endpoint)
    instance = launch(api); group = '/aws/ec2/' + instance
    first = marker(logs, group, 'native-guest-stdout')
    path = database.with_suffix('.ec2') / instance / 'console.log'
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, vm_tools, binary)
    with path.open('ab') as output: output.write(b'pending-without-logs-module\n')
    time.sleep(1.2)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM logs_events WHERE message='pending-without-logs-module'").fetchone()[0] == 0
    api.stop_instances(InstanceIds=[instance], Force=True)
    api.terminate_instances(InstanceIds=[instance])
    assert (database.with_suffix('.ec2-logs') / (instance + '.log')).exists()
    process.kill(); process.wait(timeout=15)
    start(emulator, vm_tools)
    assert len(marker(logs, group, 'pending-without-logs-module')) == 1
    assert marker(logs, group, 'native-guest-stdout') == first
    api.terminate_instances(InstanceIds=[instance])


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux sparse-file reclamation')
def test_console_reclamation_preserves_tail_restart_and_archived_console(emulator, vm_tools):
    process, endpoint, database = start(emulator, vm_tools)
    api = ec2_client(endpoint); logs = logs_client(endpoint)
    instance = launch(api); group = '/aws/ec2/' + instance
    api.stop_instances(InstanceIds=[instance], Force=True)
    path = database.with_suffix('.ec2') / instance / 'console.log'
    payload = b'\n' + b'~' * (2 * 1024 * 1024 + 123) + b'\nconsole-tail-after-reclaim\n'
    with path.open('ab') as output: output.write(payload)
    expected = api.get_console_output(InstanceId=instance)['Output']
    marker(logs, group, 'console-tail-after-reclaim')
    stored = records(logs, group)
    assert sum(event['message'].count('~') for event in stored if '~~~' in event['message']) == 2 * 1024 * 1024 + 123
    until(lambda: path.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, timeout=10)
    status = path.stat()
    assert status.st_size >= len(payload)
    assert status.st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, status
    assert api.get_console_output(InstanceId=instance)['Output'] == expected
    assert expected == payload[-65536:].decode()
    process.kill(); process.wait(timeout=10); start(emulator, vm_tools)
    assert api.get_console_output(InstanceId=instance)['Output'] == expected
    assert records(logs, group) == stored
    api.terminate_instances(InstanceIds=[instance])
    archive = database.with_suffix('.ec2-logs') / (instance + '.log')
    assert archive.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192
    assert api.get_console_output(InstanceId=instance)['Output'] == expected
    assert records(logs, group) == stored
