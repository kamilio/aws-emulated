import os

from test_ecr import client, fails, manifest


def test_pull_settings_scope_paging_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ECR_BINARY')
    _, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    other = client(endpoint, region='us-west-2')
    name = 'BLOB_MOUNTING'
    assert api.get_account_setting(name=name)['value'] == 'DISABLED'
    assert api.put_account_setting(name=name, value='ENABLED')['value'] == 'ENABLED'
    assert other.get_account_setting(name=name)['value'] == 'DISABLED'
    roles = ['arn:aws:iam::123456789012:role/' + role for role in ('builder', 'puller')]
    for role in roles:
        assert api.register_pull_time_update_exclusion(principalArn=role)['principalArn'] == role
    fails('ExclusionAlreadyExistsException', api.register_pull_time_update_exclusion, principalArn=roles[0])
    assert other.list_pull_time_update_exclusions()['pullTimeUpdateExclusions'] == []
    page = api.list_pull_time_update_exclusions(maxResults=1)
    emulator.stop()
    emulator(executable=binary)
    assert api.get_account_setting(name=name)['value'] == 'ENABLED'
    tail = api.list_pull_time_update_exclusions(maxResults=1, nextToken=page['nextToken'])
    assert page['pullTimeUpdateExclusions'] + tail['pullTimeUpdateExclusions'] == roles
    assert 'nextToken' not in tail
    api.deregister_pull_time_update_exclusion(principalArn=roles[0])
    assert api.list_pull_time_update_exclusions()['pullTimeUpdateExclusions'] == roles[1:]
    fails('ExclusionNotFoundException', api.deregister_pull_time_update_exclusion, principalArn=roles[0])


def test_batch_pull_timestamp_survives_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ECR_BINARY')
    _, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    api.create_repository(repositoryName='pulls')
    body = manifest(api, 'pulls')
    api.put_image(repositoryName='pulls', imageTag='latest', imageManifest=body)

    def details():
        return api.describe_images(repositoryName='pulls')['imageDetails'][0]

    assert 'lastRecordedPullTime' not in details()
    for attempt in range(2):
        result = api.batch_get_image(repositoryName='pulls', imageIds=[{'imageTag': 'latest'}])
        assert result['images'][0]['imageManifest'] == body
        if attempt == 0:
            timestamp = details()['lastRecordedPullTime']
            emulator.stop()
            emulator(executable=binary)
        else:
            assert details()['lastRecordedPullTime'] == timestamp
