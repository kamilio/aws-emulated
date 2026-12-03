import concurrent.futures
import json
import os
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

from test_appconfig import client, resources, upload, deploy, error
from test_discovered_logs import services
from test_service_discovery import publish


def data_client(endpoint, account='test', region='us-east-1'):
    return boto3.client('appconfigdata', endpoint_url=endpoint, aws_access_key_id=account,
                        aws_secret_access_key='test', region_name=region,
                        config=Config(retries={'max_attempts': 0}, read_timeout=15))


def start(api, ids, **args):
    app, env, profile, _ = ids
    return api.start_configuration_session(ApplicationIdentifier=app, EnvironmentIdentifier=env,
                                            ConfigurationProfileIdentifier=profile, **args)['InitialConfigurationToken']


def poll(api, token):
    response = api.get_latest_configuration(ConfigurationToken=token)
    return response, response['Configuration'].read()


@pytest.fixture(params=['combined', 'independent'])
def configuration(request, emulator, services):
    if request.param == 'combined':
        binary = os.environ.get('AWS_MOCK_APPCONFIGDATA_COMBINED_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_APPCONFIGDATA_COMBINED_BINARY')
        process, endpoint, database = emulator(executable=binary)
        def restart():
            process.kill(); process.wait(timeout=10)
            emulator(executable=binary)
        return client(endpoint), data_client(endpoint), database, database, restart
    manager, management, manager_db = services('appconfig')
    data, endpoint, database = services('appconfigdata')
    def restart():
        data.kill(); data.wait(timeout=10)
        manager.kill(); manager.wait(timeout=10)
        services('appconfigdata'); services('appconfig')
    return client(management), data_client(endpoint), database, manager_db, restart


def test_poll_deploy_changes_restart_binary_and_labels(configuration):
    api, data, database, _, restart = configuration
    ids = resources(api)
    token = start(data, ids)
    response, content = poll(data, token)
    assert content == b'' and response['NextPollIntervalInSeconds'] == 15
    error('BadRequestException', data.get_latest_configuration, ConfigurationToken=token)
    token = response['NextPollConfigurationToken']
    app, env, profile, strategy = ids
    upload(api, app, profile, b'\x00\xfflocal\n', VersionLabel='release-one')
    deploy(api, *ids, 1)
    response, content = poll(data, token)
    assert content == b'\x00\xfflocal\n' and response['VersionLabel'] == 'release-one'
    assert response['ContentType'] == 'application/octet-stream'
    token = response['NextPollConfigurationToken']
    restart()
    response, content = poll(data, token)
    assert content == b'' and response['VersionLabel'] == ''
    upload(api, app, profile, b'')
    deploy(api, *ids, 2)
    response, content = poll(data, response['NextPollConfigurationToken'])
    assert content == b'' and response['VersionLabel'] == '2'
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM appconfig_sessions').fetchone()[0] == 1
        raw = db.execute('SELECT document FROM appconfig_sessions').fetchone()[0]
        assert 'release-one' not in raw and 'Content' not in raw


def test_name_binding_scope_and_deleted_resources(configuration):
    api, data, database, _, _ = configuration
    ids = resources(api)
    app, env, profile, strategy = ids
    upload(api, app, profile, b'owned'); deploy(api, *ids, 1)
    token = start(data, ['application', 'development', 'settings', strategy])
    for other in [data_client(data.meta.endpoint_url, region='us-west-2'), data_client(data.meta.endpoint_url, account='111122223333')]:
        error('BadRequestException', other.get_latest_configuration, ConfigurationToken=token)
    api.update_application(ApplicationId=app, Name='renamed')
    api.update_environment(ApplicationId=app, EnvironmentId=env, Name='renamed')
    api.update_configuration_profile(ApplicationId=app, ConfigurationProfileId=profile, Name='renamed')
    resources(api)  # Reusing all the old names must not redirect the session.
    response, content = poll(data, token)
    assert content == b'owned'
    token = response['NextPollConfigurationToken']
    api.delete_environment(ApplicationId=app, EnvironmentId=env)
    api.create_environment(ApplicationId=app, Name=env)
    error('ResourceNotFoundException', data.get_latest_configuration, ConfigurationToken=token)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM appconfig_sessions WHERE token=?', (token,)).fetchone()[0] == 1


def test_concurrent_single_use_and_failed_token_commit(configuration):
    api, data, database, _, _ = configuration
    ids = resources(api)
    upload(api, ids[0], ids[2], b'atomic'); deploy(api, *ids, 1)
    token = start(data, ids)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_token BEFORE INSERT ON appconfig_sessions BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError', data.get_latest_configuration, ConfigurationToken=token)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM appconfig_sessions WHERE token=?', (token,)).fetchone()[0] == 1
        db.execute('DROP TRIGGER reject_token')
    def use():
        try: return poll(data, token)
        except ClientError as e: return e.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: use(), range(8)))
    successes = [v for v in results if isinstance(v, tuple)]
    assert len(successes) == 1 and successes[0][1] == b'atomic'
    assert results.count('BadRequestException') == 7
    assert poll(data, successes[0][0]['NextPollConfigurationToken'])[1] == b''


def test_expiry_and_explicit_poll_interval_preserve_token(configuration):
    api, data, database, _, _ = configuration
    ids = resources(api)
    for interval in [0, 14, 86401, 15.5, True, "15"]:
        response = requests.post(data.meta.endpoint_url + '/configurationsessions', headers={
            'Authorization': 'AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/appconfig/aws4_request, SignedHeaders=host, Signature=local'},
            json={'ApplicationIdentifier': ids[0], 'EnvironmentIdentifier': ids[1], 'ConfigurationProfileIdentifier': ids[2],
                  'RequiredMinimumPollIntervalInSeconds': interval}, timeout=5)
        assert response.status_code == 400 and response.json()['__type'] == 'BadRequestException'
    token = start(data, ids, RequiredMinimumPollIntervalInSeconds=15)
    response, _ = poll(data, token)
    token = response['NextPollConfigurationToken']
    with pytest.raises(ClientError) as caught: poll(data, token)
    assert caught.value.response['Details']['InvalidParameters']['ConfigurationToken']['Problem'] == 'PollIntervalNotSatisfied'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM appconfig_sessions WHERE token=?', (token,)).fetchone()[0] == 1
        db.execute("UPDATE appconfig_sessions SET document=json_set(document,'$.LastPolledAt',?) WHERE token=?", (time.time() - 16, token))
    response, _ = poll(data, token)
    token = response['NextPollConfigurationToken']
    with sqlite3.connect(database) as db: db.execute('UPDATE appconfig_sessions SET expires=? WHERE token=?', (time.time() - 1, token))
    with pytest.raises(ClientError) as caught: poll(data, token)
    assert caught.value.response['Details']['InvalidParameters']['ConfigurationToken']['Problem'] == 'Expired'


def test_independent_outages_owner_changes_and_recovery(services, emulator, tmp_path):
    manager, endpoint, _ = services('appconfig')
    _, data_endpoint, database = services('appconfigdata')
    api, data = client(endpoint), data_client(data_endpoint)
    ids = resources(api); upload(api, ids[0], ids[2], b'owner'); deploy(api, *ids, 1)
    token = start(data, ids)
    manager.kill(); manager.wait(timeout=10)
    error('InternalError', data.get_latest_configuration, ConfigurationToken=token)
    publish(tmp_path, {'appconfigdata': data_endpoint})
    error('ServiceDisabled', data.get_latest_configuration, ConfigurationToken=token)
    (tmp_path / 'endpoints.json').write_text('invalid json')
    with pytest.raises(ClientError): poll(data, token)
    services('appconfig')
    _, other, _ = emulator(executable=os.environ['AWS_MOCK_APPCONFIG_BINARY'])
    publish(tmp_path, {'appconfig': other, 'appconfigdata': data_endpoint})
    error('ConflictException', data.get_latest_configuration, ConfigurationToken=token)
    publish(tmp_path, services.endpoints)
    assert poll(data, token)[1] == b'owner'
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='appconfig_resources'").fetchone()


def test_slow_remote_read_releases_locks_and_loses_concurrent_token_race(services, tmp_path):
    _, endpoint, _ = services('appconfig')
    _, data_endpoint, _ = services('appconfigdata')
    api, data = client(endpoint), data_client(data_endpoint)
    ids = resources(api); upload(api, ids[0], ids[2], b'once'); deploy(api, *ids, 1)
    token = start(data, ids)
    entered, release = threading.Event(), threading.Event()
    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            reply = requests.post(endpoint, headers={'authorization': self.headers['authorization'], 'x-amz-target': self.headers['x-amz-target']}, data=body, timeout=5)
            if self.headers['x-amz-target'].endswith('ReadConfiguration'):
                entered.set(); assert release.wait(10)
            self.send_response(reply.status_code); self.send_header('Content-Type', 'application/json'); self.end_headers(); self.wfile.write(reply.content)
        def log_message(self, *args): pass
    proxy = ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    thread = threading.Thread(target=proxy.serve_forever, daemon=True); thread.start()
    try:
        publish(tmp_path, {**services.endpoints, 'appconfig': f'http://127.0.0.1:{proxy.server_port}'})
        with concurrent.futures.ThreadPoolExecutor() as pool:
            waiting = pool.submit(poll, data, token)
            try:
                assert entered.wait(5)
                # Session creation needs this same data database and must not wait
                # for the delayed poll's management response.
                assert start(data, ids)
                publish(tmp_path, services.endpoints)
                assert poll(data, token)[1] == b'once'
            finally: release.set()
            with pytest.raises(ClientError) as caught: waiting.result(timeout=10)
            assert caught.value.response['Error']['Code'] == 'BadRequestException'
    finally:
        release.set(); proxy.shutdown(); proxy.server_close(); thread.join(timeout=5)


def test_remote_sessions_keep_owner_when_management_module_is_added(services, emulator, tmp_path):
    _, management, _ = services('appconfig')
    api = client(management); ids = resources(api)
    upload(api, ids[0], ids[2], b'remote'); deploy(api, *ids, 1)
    source = os.environ['AWS_MOCK_APPCONFIGDATA_BINARY']
    combined = os.environ['AWS_MOCK_APPCONFIGDATA_COMBINED_BINARY']
    process, endpoint, _ = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=source)
    data = data_client(endpoint); token = start(data, ids)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=combined)
    local = client(endpoint); resources(local)
    response, content = poll(data, token)
    assert content == b'remote'
    token = response['NextPollConfigurationToken']
    upload(api, ids[0], ids[2], b'remote-updated'); deploy(api, *ids, 2)
    process.kill(); process.wait(timeout=10)
    emulator(executable=source)
    assert poll(data, token)[1] == b'remote-updated'
    error('ServiceDisabled', start, api=data, ids=ids)


def test_local_sessions_pause_on_module_removal_and_upgrade_legacy_state(services, emulator, tmp_path):
    _, management, _ = services('appconfig')
    resources(client(management))
    old = os.environ['AWS_MOCK_APPCONFIG_LEGACY_BINARY']
    source = os.environ['AWS_MOCK_APPCONFIGDATA_BINARY']
    combined = os.environ['AWS_MOCK_APPCONFIGDATA_COMBINED_BINARY']
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=old)
    api = client(endpoint); ids = resources(api)
    upload(api, ids[0], ids[2], b'legacy'); deploy(api, *ids, 1)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='appconfig_owner'").fetchone()
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=combined)
    data = data_client(endpoint); token = start(data, ids)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=source)
    error('ServiceDisabled', data.get_latest_configuration, ConfigurationToken=token)
    error('ServiceDisabled', start, api=data, ids=ids)
    process.kill(); process.wait(timeout=10)
    emulator(executable=combined)
    assert poll(data, token)[1] == b'legacy'


def test_aws_cli_reads_deployed_configuration(configuration, tmp_path):
    from test_logs_cli import cli
    api, data, _, _, _ = configuration
    ids = resources(api); upload(api, ids[0], ids[2], b'\x00\xffcli'); deploy(api, *ids, 1)
    session = json.loads(cli(data.meta.endpoint_url, 'appconfigdata', 'start-configuration-session',
                             '--application-identifier', ids[0], '--environment-identifier', ids[1],
                             '--configuration-profile-identifier', ids[2]))
    output = tmp_path / 'configuration.bin'
    response = json.loads(cli(data.meta.endpoint_url, 'appconfigdata', 'get-latest-configuration',
                              '--configuration-token', session['InitialConfigurationToken'], str(output)))
    assert output.read_bytes() == b'\x00\xffcli'
    assert response['NextPollIntervalInSeconds'] == 15 and response['VersionLabel'] == '1'
