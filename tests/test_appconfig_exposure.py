"""Exercise treatment payloads through the AWS SDK and optional native AppConfig Agent."""
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time

import pytest
import requests

from test_appconfig import deploy
from test_appconfig_experiments import setup, request
from test_appconfigdata import configuration, services, start
from test_appconfig_feature_flags import ACCEPT, AUTH, decoded


def read(data, token):
    response = requests.get(data.meta.endpoint_url + '/configuration', params={'configuration_token': token}, headers={'Authorization': AUTH, 'Accept': ACCEPT}, timeout=10)
    assert response.status_code == 200, response.text
    return response.headers['next-poll-configuration-token'], response


def legacy(api, ids, version=None):
    params = {'client_id': 'local-agent'}
    if version is not None: params['client_configuration_version'] = version
    response = requests.get(f'{api.meta.endpoint_url}/applications/{ids[0]}/environments/{ids[1]}/configurations/{ids[2]}', params=params, headers={'Authorization': AUTH, 'Accept': ACCEPT}, timeout=10)
    assert response.status_code in (200, 204), response.text
    return response


def test_experiment_delivery_versions_overrides_stop_and_restart(configuration):
    api, data, _, _, restart = configuration
    ids = setup(api); deploy(api, *ids, 1)
    experiment = api.create_experiment_definition(**request(ids))
    identifiers = dict(ApplicationIdentifier=ids[0], ExperimentDefinitionIdentifier=experiment['Id'])
    token, initial = read(data, start(data, ids))
    assert initial.json() == {'checkout': {'enabled': False}}
    baseline = legacy(api, ids)
    assert baseline.headers['configuration-version'] == '1'
    run = api.start_experiment_run(**identifiers, ExposurePercentage=0, TreatmentOverrides={'Inline': {'preview': 't1'}})
    token, active = read(data, token)
    values = decoded(active.content)['checkout']
    assert json.loads(values[0][1]) == {'_variant': '__t1__', 'enabled': True, 'price': 12.5}
    assert json.loads(values[-1]) == {'enabled': False}
    token, unchanged = read(data, token); assert unchanged.content == b''
    api.update_experiment_run(**identifiers, Run=run['Run'], Description='Documentation only')
    token, unchanged = read(data, token); assert unchanged.content == b''
    raw = requests.get(data.meta.endpoint_url + '/configuration', params={'configuration_token': start(data, ids)}, headers={'Authorization': AUTH}, timeout=10)
    assert raw.status_code == 200
    assert [v['name'] for v in raw.json()['values']['checkout']['_variants']] == ['__t1__', 'default']
    hosted = api.get_hosted_configuration_version(ApplicationId=ids[0], ConfigurationProfileId=ids[2], VersionNumber=1)['Content'].read()
    assert json.loads(hosted)['values']['checkout'] == {'enabled': False}
    current = legacy(api, ids, '1')
    version = current.headers['configuration-version']; assert version != '1'
    assert legacy(api, ids, version).status_code == 204
    restart()
    token, unchanged = read(data, token); assert unchanged.content == b''
    api.update_experiment_run(**identifiers, Run=run['Run'], ExposurePercentage=100, TreatmentOverrides={'Inline': {}})
    token, updated = read(data, token)
    assert updated.content != active.content
    token, unchanged = read(data, token); assert unchanged.content == b''
    api.stop_experiment_run(**identifiers, Run=run['Run'])
    token, stopped = read(data, token)
    assert stopped.json() == initial.json()
    assert legacy(api, ids, version).headers['configuration-version'] == '1'
    token, unchanged = read(data, token); assert unchanged.content == b''


@contextlib.contextmanager
def native_agent(tmp_path, content, content_type):
    executable = os.environ.get('AWS_MOCK_APPCONFIG_AGENT_BINARY')
    if not executable: pytest.skip('Set AWS_MOCK_APPCONFIG_AGENT_BINARY to the native AppConfig Agent executable')
    directory = tmp_path / f'agent-{time.monotonic_ns()}'
    directory.mkdir()
    suffix = '.application%ion%type=AWS.AppConfig.FeatureFlags' if content_type == ACCEPT else '.json'
    (directory / ('app:env:flags' + suffix)).write_bytes(content)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
    env = {**os.environ, 'LOCAL_DEVELOPMENT_DIRECTORY': str(directory), 'HTTP_PORT': str(port), 'AWS_REGION': 'us-east-1', 'AWS_ACCESS_KEY_ID': 'test', 'AWS_SECRET_ACCESS_KEY': 'test', 'AWS_EC2_METADATA_DISABLED': 'true'}
    with (directory / 'agent.log').open('w') as output:
        process = subprocess.Popen([executable], env=env, stdout=output, stderr=output)
        def evaluate(entity, country='US'):
            result = requests.get(f'http://127.0.0.1:{port}/applications/app/environments/env/configurations/flags?flag=checkout', headers={**({'Entity-Id': entity} if entity is not None else {}), 'Context': f'country={country}'}, timeout=5)
            assert result.status_code == 200, result.text
            return result.json()
        try:
            deadline = time.monotonic() + 5
            while True:
                try: evaluate('ready'); break
                except requests.ConnectionError:
                    assert time.monotonic() < deadline
                    time.sleep(.02)
            yield evaluate
        finally:
            process.terminate(); process.wait(timeout=10)


def test_native_agent_evaluates_entity_overrides_audience_and_stable_weighted_splits(configuration, tmp_path):
    if not os.environ.get('AWS_MOCK_APPCONFIG_AGENT_BINARY'): pytest.skip('Set AWS_MOCK_APPCONFIG_AGENT_BINARY')
    api, data, _, _, _ = configuration
    ids = setup(api); deploy(api, *ids, 1)
    definition = request(ids)
    definition['Treatments'][0]['Weight'] = 2
    definition['AudienceRule'] = '(and (in $country ["US" "GB"]) (not (eq $country "GB")) (contains $country "U") (lt 1.2 2.5) (ne $country "CA") (gt 2 1) (gte 2 2) (lte 1 1))'
    experiment = api.create_experiment_definition(**definition)
    identifiers = dict(ApplicationIdentifier=ids[0], ExperimentDefinitionIdentifier=experiment['Id'])
    run = api.start_experiment_run(**identifiers, ExposurePercentage=0, TreatmentOverrides={'Inline': {'preview': 't1'}})
    token, response = read(data, start(data, ids))
    with native_agent(tmp_path, response.content, response.headers['content-type']) as evaluate:
        assert evaluate('preview', 'CA') == {'_variant': '__t1__', 'enabled': True, 'price': 12.5}
        assert evaluate('ordinary') == {'enabled': False}
    api.update_experiment_run(**identifiers, Run=run['Run'], ExposurePercentage=30, TreatmentOverrides={'Inline': {}})
    token, response = read(data, token)
    with native_agent(tmp_path, response.content, response.headers['content-type']) as evaluate:
        initial = {str(i): evaluate(str(i)) for i in range(200)}
        exposed = {entity: value for entity, value in initial.items() if '_variant' in value}
        assert 25 < len(exposed) < 100
        assert evaluate('outside', 'CA') == {'enabled': False}
        assert evaluate(None) == {'enabled': False}
        assert all(evaluate(entity) == value for entity, value in exposed.items())
    api.update_experiment_run(**identifiers, Run=run['Run'], ExposurePercentage=100)
    token, response = read(data, token)
    with native_agent(tmp_path, response.content, response.headers['content-type']) as evaluate:
        assert all(evaluate(entity) == value for entity, value in exposed.items())
        assigned = [evaluate(str(i))['_variant'] for i in range(200)]
        assert 40 < assigned.count('__c__') < 100 and set(assigned) == {'__c__', '__t1__'}
        assert evaluate('outside', 'CA') == {'enabled': False}
        assert evaluate(None) == {'enabled': False}
    api.stop_experiment_run(**identifiers, Run=run['Run'])
    token, response = read(data, token)
    with native_agent(tmp_path, response.content, response.headers['content-type']) as evaluate:
        assert evaluate('preview') == {'enabled': False}
