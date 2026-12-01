"""Typed SSM parameters validate images through an independent EC2 process."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import sqlite3
import threading

import pytest
import requests
from botocore.exceptions import BotoCoreError, ClientError

from test_discovered_logs import services
from test_ec2_ssm import AMI, SECOND, parameter, error
from test_instances import vm_tools
from test_ec2_images import registration
from test_ebs_snapshots import snapshot
from test_rds import client
from test_service_discovery import publish


def ec2_arguments(vm_tools):
    qemu, qemu_img, image = vm_tools
    return ('--qemu', qemu, '--qemu-img', qemu_img,
            '--ec2-image', f'{AMI}={image}', '--ec2-image', f'{SECOND}={image}')


@pytest.fixture
def independent(services, vm_tools):
    target, endpoint, _ = services('ec2', *ec2_arguments(vm_tools))
    source, source_endpoint, database = services('ssm')
    return client(source_endpoint, 'ssm'), client(endpoint, 'ec2'), source, target, database


@contextmanager
def delayed_images(services, tmp_path):
    accepted, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(services.endpoints['ec2'], data=body,
                    headers={k:v for k,v in self.headers.items() if k.lower()!='host'}, timeout=5)
            if not accepted.is_set():
                accepted.set(); release.wait(10)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length', str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    publish(tmp_path, dict(services.endpoints, ec2=f'http://127.0.0.1:{server.server_port}'))
    try: yield accepted, release
    finally:
        release.set(); server.shutdown(); server.server_close(); thread.join(timeout=5)
        publish(tmp_path, services.endpoints)


def test_validation_history_rollback_and_independent_restarts(independent, services, vm_tools):
    api, ec2, source, target, database = independent
    assert parameter(api)['Version'] == 1
    before = api.get_parameter(Name='/app/image')['Parameter']
    for value in ['ami-invalid', 'ami-00000000000000003', AMI+','+SECOND, 'resolve:ssm:/app/image']:
        error('ValidationException', parameter, api, value=value, Overwrite=True)
        assert api.get_parameter(Name='/app/image')['Parameter'] == before
    for kind in ['StringList', 'SecureString']:
        error('ValidationException', api.put_parameter, Name='/invalid', Type=kind, Value=AMI, DataType='aws:ec2:image')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
        db.execute("CREATE TRIGGER reject_version BEFORE INSERT ON ssm_versions BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', parameter, api, value=SECOND, Overwrite=True)
    assert api.get_parameter(Name='/app/image')['Parameter'] == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_version')
    api.label_parameter_version(Name='/app/image', Labels=['stable'])
    # Overwrites inherit DataType and must still perform image validation.
    error('ValidationException', api.put_parameter, Name='/app/image', Value='ami-invalid', Overwrite=True)
    assert api.put_parameter(Name='/app/image', Value=SECOND, Overwrite=True)['Version'] == 2
    source.kill(); source.wait(timeout=10); services('ssm')
    target.kill(); target.wait(timeout=10); services('ec2', *ec2_arguments(vm_tools))
    assert api.get_parameter(Name='/app/image:stable')['Parameter']['Value'] == AMI
    assert api.get_parameter(Name='/app/image')['Parameter']['Value'] == SECOND
    assert [p['DataType'] for p in api.get_parameter_history(Name='/app/image')['Parameters']] == ['aws:ec2:image']*2
    assert parameter(api, Overwrite=True)['Version'] == 3


def test_registered_images_scope_and_deregistration(independent, services):
    api, ec2, _, _, _ = independent
    volume = ec2.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(ec2, VolumeId=volume)['SnapshotId']
    image = ec2.register_image(**registration(sid))['ImageId']
    try:
        parameter(api, value=image)
        for account, region in [('111111111111', 'us-east-1'), ('000000000000', 'eu-west-1')]:
            other = client(services.endpoints['ssm'], 'ssm', account=account, region=region)
            error('ValidationException', parameter, other, value=image)
            assert parameter(other)['Version'] == 1  # mapped images exist in each scope
        ec2.deregister_image(ImageId=image)
        error('ValidationException', parameter, api, value=image, Overwrite=True)
        assert api.get_parameter(Name='/app/image')['Parameter']['Value'] == image
    finally:
        ec2.delete_snapshot(SnapshotId=sid); ec2.delete_volume(VolumeId=volume)


def test_dependency_outage_preserves_values_and_plain_writes(independent, services, tmp_path):
    api, _, _, target, _ = independent
    parameter(api)
    target.kill(); target.wait(timeout=10)
    error('InternalError', parameter, api, value=SECOND, Overwrite=True)
    assert api.get_parameter(Name='/app/image')['Parameter']['Value'] == AMI
    publish(tmp_path, {'ssm': services.endpoints['ssm']})
    error('ServiceDisabled', parameter, api, name='/missing-dependency')
    error('ParameterNotFound', api.get_parameter, Name='/missing-dependency')
    assert api.put_parameter(Name='/text', Type='String', Value='still works')['Version'] == 1


@pytest.mark.parametrize('change', ['overwrite', 'delete', 'tag'])
def test_inflight_validation_rechecks_source(independent, services, tmp_path, change):
    api, _, _, _, _ = independent
    parameter(api)
    with delayed_images(services, tmp_path) as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(parameter, api, value=SECOND, Overwrite=True)
        assert accepted.wait(5)
        if change == 'overwrite':
            assert parameter(api, Overwrite=True)['Version'] == 2
        elif change == 'delete':
            api.delete_parameter(Name='/app/image')
        else:
            api.add_tags_to_resource(ResourceType='Parameter', ResourceId='/app/image', Tags=[{'Key':'owner', 'Value':'concurrent'}])
        release.set()
        if change == 'delete':
            with pytest.raises(ClientError, match='ParameterNotFound'): future.result(timeout=10)
            error('ParameterNotFound', api.get_parameter, Name='/app/image')
        else:
            assert future.result(timeout=10)['Version'] == (3 if change == 'overwrite' else 2)
            assert api.get_parameter(Name='/app/image')['Parameter']['Value'] == SECOND
            if change == 'tag':
                assert api.list_tags_for_resource(ResourceType='Parameter', ResourceId='/app/image')['TagList'] == [{'Key':'owner', 'Value':'concurrent'}]


def test_crash_during_validation_leaves_no_partial_version(independent, services, tmp_path):
    api, _, source, _, _ = independent
    parameter(api)
    with delayed_images(services, tmp_path) as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(parameter, api, value=SECOND, Overwrite=True)
        assert accepted.wait(5)
        source.kill(); source.wait(timeout=10); release.set()
        with pytest.raises(BotoCoreError): future.result(timeout=10)
    services('ssm')
    assert api.get_parameter(Name='/app/image')['Parameter']['Value'] == AMI
    assert len(api.get_parameter_history(Name='/app/image')['Parameters']) == 1
    assert parameter(api, value=SECOND, Overwrite=True)['Version'] == 2


def test_compiled_ec2_is_authoritative(emulator, services, vm_tools, tmp_path):
    binary = os.environ.get('AWS_MOCK_SSM_FULL_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_SSM_FULL_BINARY')
    services('ec2', *ec2_arguments(vm_tools))
    qemu, qemu_img, image = vm_tools
    _, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'),
        '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = client(endpoint, 'ssm')
    parameter(api)
    error('ValidationException', parameter, api, value=SECOND, Overwrite=True)


def test_local_crypto_modules_allow_remote_image_validation(emulator, services, vm_tools, tmp_path):
    binary = os.environ.get('AWS_MOCK_SSM_CRYPTO_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_SSM_CRYPTO_BINARY')
    services('ec2', *ec2_arguments(vm_tools))
    _, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    api = client(endpoint, 'ssm')
    assert parameter(api)['Version'] == 1
    api.put_parameter(Name='/encrypted', Type='SecureString', Value='local kms')
    assert api.get_parameter(Name='/encrypted', WithDecryption=True)['Parameter']['Value'] == 'local kms'
