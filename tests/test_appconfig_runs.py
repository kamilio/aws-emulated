"""Experiment run control-plane behavior through the AWS SDK."""
import json
import os

from test_appconfig import client, deploy, error, upload
from test_appconfig_experiments import setup, request


def create(emulator, deployed=True):
    _, address, _ = emulator(executable=os.environ.get('AWS_MOCK_APPCONFIG_BINARY'))
    api = client(address)
    ids = setup(api)
    if deployed:
        deploy(api, *ids, 1)
    definition = api.create_experiment_definition(**request(ids))
    args = dict(ApplicationIdentifier=ids[0], ExperimentDefinitionIdentifier=definition['Id'])
    return api, ids, definition, args


def test_run_updates_events_and_durable_snapshot(emulator):
    api, ids, definition, args = create(emulator)
    run = api.start_experiment_run(**args, ExposurePercentage=10, Description='first', DeploymentParameters={'Tags': {'purpose': 'experiment'}})
    assert run['Run'] == 1 and run['Status'] == 'RUNNING'
    assert run['ExperimentDefinitionSnapshot']['Control'] == definition['Control']
    target = dict(args, Run=1)
    api.update_experiment_run(**target, Description='description only')
    overrides = {'Inline': {'entity': definition['Treatments'][0]['Key']}}
    api.update_experiment_run(**target, ExposurePercentage=40, TreatmentOverrides=overrides)
    for changes in [{'ExposurePercentage': 20}, {'TreatmentOverrides': {'Inline': {'entity': 'missing'}}}]:
        error('BadRequestException', api.update_experiment_run, **target, **changes)
    current = api.get_experiment_run(**target)
    assert current['ExposurePercentage'] == 40 and current['TreatmentOverrides'] == overrides
    events = api.list_experiment_run_events(**target)['Items']
    assert [e['EventType'] for e in events] == ['RUN_STARTED', 'EXPOSURE_UPDATED', 'OVERRIDES_UPDATED']
    assert events[0]['ExposurePercentage'] == 10
    assert 'TreatmentOverrides' not in events[0]
    assert all(':appconfig:' in event['AssociatedDeployment'] for event in events)
    assert events[1]['AssociatedDeployment'] == events[2]['AssociatedDeployment']
    assert events[0]['AssociatedDeployment'] != events[1]['AssociatedDeployment']
    assert api.list_tags_for_resource(ResourceArn=events[0]['AssociatedDeployment'])['Tags'] == {'purpose': 'experiment'}
    deployments = api.list_deployments(ApplicationId=ids[0], EnvironmentId=ids[1])['Items']
    assert len(deployments) == 3
    assert all(item['ConfigurationVersion'] == '1' for item in deployments)
    api.update_experiment_run(**target, TreatmentOverrides={'Inline': {}})
    stopped = api.stop_experiment_run(**target, Result={'ExecutiveSummary': 'ship it'})
    assert stopped['Status'] == 'DONE' and stopped['Result']['ExecutiveSummary'] == 'ship it'
    assert stopped['EndedAt'] >= stopped['StartedAt']
    error('ConflictException', api.stop_experiment_run, **target)
    error('ConflictException', api.update_experiment_run, **target, Description='late')
    api.update_experiment_definition(**args, Hypothesis='changed')
    assert api.get_experiment_run(**target)['ExperimentDefinitionSnapshot']['Hypothesis'] == 'Reduce checkout time'
    assert api.start_experiment_run(**args)['Run'] == 2
    first = api.list_experiment_runs(**args, MaxResults=1)
    assert first['Items'][0]['Run'] == 2
    assert 'ExperimentDefinitionSnapshot' not in first['Items'][0]
    assert api.list_experiment_runs(**args, NextToken=first['NextToken'])['Items'][0]['Run'] == 1
    assert [r['Run'] for r in api.list_experiment_runs(**args, Status='DONE')['Items']] == [1]
    error('BadRequestException', api.list_experiment_runs, **args, Status='DONE', NextToken=first['NextToken'])
    first = api.list_experiment_run_events(**target, MaxResults=1)
    assert first['Items'][0]['EventType'] == 'RUN_STARTED'
    rest = api.list_experiment_run_events(**target, NextToken=first['NextToken'])
    assert len(rest['Items']) == 4 and rest['Items'][-1]['EventType'] == 'RUN_STOPPED'
    error('BadRequestException', api.list_experiment_run_events, **args, Run=2, NextToken=first['NextToken'])


def test_start_requires_deployed_flag_and_rejects_same_flag_concurrency(emulator):
    api, ids, definition, args = create(emulator, deployed=False)
    error('BadRequestException', api.start_experiment_run, **args)
    second = api.create_experiment_definition(**request(ids, 'second'))
    # Deploy a version without the flag; the newest uploaded version alone is insufficient.
    version = upload(api, ids[0], ids[2], json.dumps({'version': '1', 'flags': {}, 'values': {}}).encode())
    deploy(api, *ids, version['VersionNumber'])
    before = api.list_deployments(ApplicationId=ids[0], EnvironmentId=ids[1])['Items']
    error('BadRequestException', api.start_experiment_run, **args)
    assert api.list_experiment_runs(**args)['Items'] == []
    assert api.get_experiment_definition(**args)['Status'] == 'IDLE'
    assert api.list_deployments(ApplicationId=ids[0], EnvironmentId=ids[1])['Items'] == before
    deploy(api, *ids, 1)
    other = dict(args, ExperimentDefinitionIdentifier=second['Id'])
    api.start_experiment_run(**args)
    error('ConflictException', api.start_experiment_run, **args)
    error('ConflictException', api.start_experiment_run, **other)
    api.stop_experiment_run(**args, Run=1)
    assert api.start_experiment_run(**other)['Status'] == 'RUNNING'


def test_run_validation_scope_and_archived_definitions(emulator):
    api, ids, definition, args = create(emulator)
    error('BadRequestException', api.start_experiment_run, **args, TreatmentOverrides={'Inline': {'e': 'invalid'}})
    error('BadRequestException', api.start_experiment_run, **args, DeploymentParameters={'DynamicExtensionParameters': {'x': 'y'}})
    assert api.list_experiment_runs(**args)['Items'] == []
    api.start_experiment_run(**args)
    for other in [client(api.meta.endpoint_url, region='us-west-2'), client(api.meta.endpoint_url, account='111122223333')]:
        error('ResourceNotFoundException', other.get_experiment_run, **args, Run=1)
    error('ResourceNotFoundException', api.get_experiment_run, **args, Run=99)
    api.stop_experiment_run(**args, Run=1)
    api.delete_experiment_definition(**args)
    error('ConflictException', api.start_experiment_run, **args)


def test_concurrent_starts_allow_only_one_running_flag(emulator):
    import concurrent.futures
    from botocore.exceptions import ClientError
    api, ids, definition, args = create(emulator)
    second = api.create_experiment_definition(**request(ids, 'parallel'))
    other = dict(args, ExperimentDefinitionIdentifier=second['Id'])

    def start(parameters):
        try:
            return api.start_experiment_run(**parameters)['Status']
        except ClientError as exception:
            return exception.response['Error']['Code']

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(start, [args, other]))
    assert sorted(outcomes) == ['ConflictException', 'RUNNING']
    runs = api.list_experiment_runs(**args)['Items'] + api.list_experiment_runs(**other)['Items']
    assert len(runs) == 1
