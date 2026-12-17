"""A live run owns its target resources until it stops."""
from test_appconfig import client, deploy, error
from test_appconfig_experiments import request, setup


def test_run_tags_dependencies_and_archived_history_survive_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    ids = setup(api)
    app, env, profile, _ = ids
    deploy(api, *ids, 1)
    definition = api.create_experiment_definition(**request(ids))['Id']
    target = dict(ApplicationIdentifier=app, ExperimentDefinitionIdentifier=definition)
    run = api.start_experiment_run(**target, Tags={'env': 'local'})['Run']
    arn = f'arn:aws:appconfig:us-east-1:000000000000:application/{app}/experimentdefinition/{definition}/experimentrun/{run}'
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'env': 'local'}
    api.tag_resource(ResourceArn=arn, Tags={'owner': 'jobs'})
    api.untag_resource(ResourceArn=arn, TagKeys=['env'])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'owner': 'jobs'}
    error('ConflictException', api.delete_configuration_profile, ApplicationId=app, ConfigurationProfileId=profile)
    error('ConflictException', api.delete_environment, ApplicationId=app, EnvironmentId=env)
    error('ConflictException', api.delete_application, ApplicationId=app)
    error('ConflictException', api.delete_hosted_configuration_version,
          ApplicationId=app, ConfigurationProfileId=profile, VersionNumber=1)
    error('ConflictException', api.stop_deployment, ApplicationId=app, EnvironmentId=env,
          DeploymentNumber=2, AllowRevert=True)
    api.create_hosted_configuration_version(
        ApplicationId=app, ConfigurationProfileId=profile, ContentType='application/json',
        Content=b'{"version":"1","flags":{},"values":{}}')
    error('BadRequestException', api.start_deployment, ApplicationId=app, EnvironmentId=env,
          ConfigurationProfileId=profile, DeploymentStrategyId=ids[3], ConfigurationVersion='2')
    assert len(api.list_deployments(ApplicationId=app, EnvironmentId=env)['Items']) == 2
    assert api.get_experiment_run(**target, Run=run)['Status'] == 'RUNNING'
    api.stop_experiment_run(**target, Run=run)
    assert deploy(api, *ids, 2)['DeploymentNumber'] == 4
    api.delete_experiment_definition(**target, DeleteType='ARCHIVE')
    assert api.get_experiment_run(**target, Run=run)['Status'] == 'DONE'
    api.delete_experiment_definition(**target, DeleteType='DESTROY')
    error('ResourceNotFoundException', api.list_tags_for_resource, ResourceArn=arn)
    api.delete_application(ApplicationId=app)
