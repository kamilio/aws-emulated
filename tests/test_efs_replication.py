"""Native EFS replication copies bytes and preserves the last successful destination."""
import json
import os
import sys
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def until(check):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.1)
    raise AssertionError('Native EFS replication did not converge')


def root(state, filesystem, region='us-east-1', account='000000000000'):
    return state.with_suffix('.efs') / account / region / filesystem


def test_replication_data_updates_deletes_symlinks_restart_and_protection(emulator):
    process, endpoint, state = emulator(); api = client(endpoint, 'efs')
    source = api.create_file_system(CreationToken='source')['FileSystemId']
    directory = root(state, source); (directory / 'nested').mkdir()
    (directory / 'nested' / 'data').write_bytes(b'first')
    (directory / 'link').symlink_to('nested/data')
    response = api.create_replication_configuration(SourceFileSystemId=source, Destinations=[{'Region': 'us-west-2'}])
    destination = response['Destinations'][0]['FileSystemId']; target = root(state, destination, 'us-west-2')
    assert response['Destinations'][0]['Status'] == 'ENABLED'
    assert (target / 'nested' / 'data').read_bytes() == b'first'
    assert (target / 'link').is_symlink() and os.readlink(target / 'link') == 'nested/data'
    remote = client(endpoint, 'efs', region='us-west-2')
    assert remote.describe_replication_configurations(FileSystemId=destination)['Replications'][0]['SourceFileSystemId'] == source
    with pytest.raises(ClientError, match='FileSystemInUse'):
        remote.update_file_system_protection(FileSystemId=destination, ReplicationOverwriteProtection='DISABLED')
    for api_, identifier in [(api, source), (remote, destination)]:
        with pytest.raises(ClientError, match='FileSystemInUse'):
            api_.delete_file_system(FileSystemId=identifier)
    # Same-size changes even with restored mtime must not be hidden by the fast path.
    original = (directory / 'nested' / 'data').stat()
    (directory / 'nested' / 'data').write_bytes(b'other')
    os.utime(directory / 'nested' / 'data', ns=(original.st_atime_ns, original.st_mtime_ns))
    until(lambda: (target / 'nested' / 'data').read_bytes() == b'other')
    (directory / 'nested' / 'data').unlink(); (directory / 'link').unlink()
    until(lambda: not (target / 'nested' / 'data').exists() and not (target / 'link').is_symlink())
    (directory / 'persisted').write_text('restart')
    until(lambda: (target / 'persisted').exists())
    process.terminate(); process.wait(timeout=10); emulator()
    (directory / 'persisted').write_text('after restart')
    until(lambda: (target / 'persisted').read_text() == 'after restart')
    other = client(endpoint, 'efs', account='111122223333')
    assert other.describe_replication_configurations()['Replications'] == []
    api.delete_replication_configuration(SourceFileSystemId=source)
    assert remote.describe_file_systems(FileSystemId=destination)['FileSystems'][0]['FileSystemProtection']['ReplicationOverwriteProtection'] == 'ENABLED'
    (directory / 'persisted').write_text('detached')
    assert (target / 'persisted').read_text() == 'after restart'
    remote.delete_file_system(FileSystemId=destination); api.delete_file_system(FileSystemId=source)
    assert not target.exists() and not directory.exists()


def test_existing_destination_preferences_errors_and_recovery(emulator):
    process, endpoint, state = emulator(); api = client(endpoint, 'efs')
    preferences = api.describe_account_preferences()['ResourceIdPreference']
    assert preferences == {'ResourceIdType': 'LONG_ID', 'Resources': ['FILE_SYSTEM', 'MOUNT_TARGET']}
    assert api.put_account_preferences(ResourceIdType='LONG_ID')['ResourceIdPreference'] == preferences
    with pytest.raises(ClientError, match='BadRequest'):
        api.put_account_preferences(ResourceIdType='SHORT_ID')
    source = api.create_file_system(CreationToken='s')['FileSystemId']
    destination = api.create_file_system(CreationToken='d')['FileSystemId']
    src, dst = root(state, source), root(state, destination)
    (src / 'file').write_text('good'); (dst / 'old').write_text('remove')
    api.update_file_system_protection(FileSystemId=source, ReplicationOverwriteProtection='DISABLED')
    with pytest.raises(ClientError, match='BadRequest'):
        api.create_replication_configuration(SourceFileSystemId=source, Destinations=[{'FileSystemId': source}])
    assert (src / 'file').read_text() == 'good'
    assert api.describe_replication_configurations()['Replications'] == []
    with pytest.raises(ClientError):
        api.create_replication_configuration(SourceFileSystemId=source, Destinations=[{'FileSystemId': destination}])
    api.update_file_system_protection(FileSystemId=destination, ReplicationOverwriteProtection='DISABLED')
    api.create_replication_configuration(SourceFileSystemId=source, Destinations=[{'FileSystemId': destination}])
    assert (dst / 'file').read_text() == 'good' and not (dst / 'old').exists()
    # Unsupported special files fail the cycle without destroying the last successful copy.
    os.mkfifo(src / 'pipe'); (src / 'file').write_text('new')
    until(lambda: api.describe_replication_configurations()['Replications'][0]['Destinations'][0]['Status'] == 'ERROR')
    assert (dst / 'file').read_text() == 'good'
    (src / 'pipe').unlink()
    until(lambda: (dst / 'file').read_text() == 'new')
    # Recover a crash between moving the previous tree away and publishing staging.
    process.terminate(); process.wait(timeout=10)
    dst.rename(dst.with_suffix('.previous')); dst.with_suffix('.staging').mkdir()
    emulator(); until(lambda: (dst / 'file').exists())
    assert (dst / 'file').read_text() == 'new'
    assert api.describe_account_preferences()['ResourceIdPreference'] == preferences
    api.delete_replication_configuration(SourceFileSystemId=source)
    for identifier in [source, destination]: api.delete_file_system(FileSystemId=identifier)


def test_native_ecs_efs_writes_replicate_without_docker(emulator, tmp_path):
    from test_elbv2 import network
    program = tmp_path / 'writer.py'
    program.write_text('import pathlib,sys\npathlib.Path(sys.argv[1]).write_text("native ECS bytes")\n')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'writer:local': {'entryPoint': [sys.executable, str(program)], 'workingDirectory': str(tmp_path)}}))
    _, endpoint, state = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    api, ecs, ec2 = client(endpoint, 'efs'), client(endpoint, 'ecs'), client(endpoint, 'ec2')
    source = api.create_file_system(CreationToken='native')['FileSystemId']
    config = api.create_replication_configuration(SourceFileSystemId=source, Destinations=[{'Region': 'us-east-1'}])
    destination = config['Destinations'][0]['FileSystemId']
    vpc, subnets = network(ec2); ecs.create_cluster(clusterName='local')
    def run(filesystem, family):
        definition = ecs.register_task_definition(family=family, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], volumes=[{'name': 'data', 'efsVolumeConfiguration': {'fileSystemId': filesystem}}, {'name': 'unused', 'efsVolumeConfiguration': {'fileSystemId': 'fs-00000000000000000'}}], containerDefinitions=[{'name': 'writer', 'image': 'writer:local', 'essential': True, 'command': ['/data/output'], 'mountPoints': [{'sourceVolume': 'data', 'containerPath': '/data'}]}])['taskDefinition']['taskDefinitionArn']
        response = ecs.run_task(cluster='local', taskDefinition=definition, launchType='FARGATE', networkConfiguration={'awsvpcConfiguration': {'subnets': [subnets[0]], 'assignPublicIp': 'DISABLED'}})
        assert not response.get('failures'), response
        arn = response['tasks'][0]['taskArn']
        return until(lambda: task if (task := ecs.describe_tasks(cluster='local', tasks=[arn])['tasks'][0])['lastStatus'] == 'STOPPED' else None)
    completed = run(source, 'writer')
    assert completed['containers'][0]['exitCode'] == 0, completed
    until(lambda: (root(state, destination) / 'output').exists())
    assert (root(state, destination) / 'output').read_text() == 'native ECS bytes'
    rejected = run(destination, 'protected-writer')
    assert 'read-only' in rejected.get('stoppedReason', '') or 'read-only' in str(rejected['containers'])
    api.delete_replication_configuration(SourceFileSystemId=source)
    for identifier in [source, destination]: api.delete_file_system(FileSystemId=identifier)
    ecs.delete_cluster(cluster='local')
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_pending_native_deletion_recovers_without_erasing_other_filesystems(emulator):
    import sqlite3
    process, endpoint, state = emulator(); api = client(endpoint, 'efs')
    deleted = api.create_file_system(CreationToken='deleted')['FileSystemId']
    retained = api.create_file_system(CreationToken='retained')['FileSystemId']
    (root(state, deleted) / 'data').write_text('delete')
    (root(state, retained) / 'data').write_text('retain')
    process.terminate(); process.wait(timeout=10)
    # Durable state left by a crash after the metadata transaction commits.
    with sqlite3.connect(state) as db:
        db.execute('DELETE FROM efs_resources WHERE id=?', [deleted])
        db.execute('INSERT INTO efs_deletions(account,region,id) VALUES(?,?,?)', ['000000000000', 'us-east-1', deleted])
    emulator(); until(lambda: not root(state, deleted).exists())
    assert (root(state, retained) / 'data').read_text() == 'retain'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM efs_deletions').fetchone()[0] == 0
    api.delete_file_system(FileSystemId=retained)
