"""ECS emits scoped partition ARNs without replacing older persisted identities."""
import os

import pytest

from test_ecs import client, definition
from test_scheduler import records


@pytest.mark.parametrize('region,partition',[('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
@pytest.mark.parametrize('legacy',[False,True])
def test_partition_resources_and_legacy_name_references(emulator,monkeypatch,region,partition,legacy):
    monkeypatch.setenv('DOCKER_HOST','unix:///unavailable/ecs-partitions.sock')
    current=os.environ.get('AWS_MOCK_ECS_BINARY');old=os.environ.get('AWS_MOCK_ECS_LEGACY_BINARY')
    if not current or (legacy and not old):pytest.skip('Set current and legacy standalone ECS binaries')
    process,endpoint,database=emulator(executable=old if legacy else current)
    api=client(endpoint,account='111122223333',region=region)
    cluster=api.create_cluster(clusterName='jobs')['cluster']
    task=definition(api,networkMode='bridge')
    arn=api.run_task(cluster='jobs',taskDefinition='app',clientToken='original')['tasks'][0]['taskArn']
    service=api.create_service(cluster='jobs',serviceName='app',taskDefinition='app',desiredCount=0)['service']
    original_partition='aws' if legacy else partition
    for value in [cluster['clusterArn'],task['taskDefinitionArn'],arn,service['serviceArn']]:
        assert value.startswith(f'arn:{original_partition}:ecs:{region}:111122223333:')
    process.kill();process.wait(timeout=10)
    emulator(executable=current)
    assert api.create_cluster(clusterName='jobs')['cluster']['clusterArn']==cluster['clusterArn']
    assert api.describe_clusters(clusters=['jobs'])['clusters'][0]['clusterArn']==cluster['clusterArn']
    assert api.describe_task_definition(taskDefinition=task['taskDefinitionArn'])['taskDefinition']['taskDefinitionArn']==task['taskDefinitionArn']
    assert api.run_task(cluster='jobs',taskDefinition='app',clientToken='original')['tasks'][0]['taskArn']==arn
    assert api.list_tasks(cluster='jobs',family='app')['taskArns']==[arn]
    assert api.describe_tasks(cluster='jobs',tasks=[arn.rsplit('/',1)[1]])['tasks'][0]['taskArn']==arn
    for value in [cluster['clusterArn'],task['taskDefinitionArn'],arn,service['serviceArn']]:
        api.tag_resource(resourceArn=value,tags=[{'key':'upgraded','value':'yes'}])
        assert api.list_tags_for_resource(resourceArn=value)['tags']==[{'key':'upgraded','value':'yes'}]
    assert api.get_task_protection(cluster='jobs',tasks=[arn])['failures'][0]['reason']=='TASK_NOT_VALID'
    assert api.describe_services(cluster='jobs',services=['app'])['services'][0]['serviceArn']==service['serviceArn']
    updated=definition(api,networkMode='bridge')
    assert updated['taskDefinitionArn'].startswith(f'arn:{partition}:ecs:')
    assert updated['registeredBy']==f'arn:{partition}:iam::111122223333:root'
    api.update_service(cluster='jobs',service='app',taskDefinition=updated['taskDefinitionArn'])
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition']['taskDefinitionArn']==updated['taskDefinitionArn']
    newer=api.run_task(cluster='jobs',taskDefinition='app',clientToken='after-upgrade')['tasks'][0]['taskArn']
    assert newer.startswith(f'arn:{partition}:ecs:')
    short=newer.rsplit('/',1)[1]
    assert api.describe_tasks(cluster='jobs',tasks=[short])['tasks'][0]['taskArn']==newer
    assert api.get_task_protection(cluster='jobs',tasks=[short])['failures'][0]['reason']=='TASK_NOT_VALID'
    assert api.get_task_protection(cluster='jobs',tasks=[newer])['failures'][0]['reason']=='TASK_NOT_VALID'
    api.stop_task(cluster='jobs',task=short)
    assert api.create_cluster(clusterName='new')['cluster']['clusterArn'].startswith(f'arn:{partition}:ecs:')
    assert records(database,'SELECT count(*) FROM ecs_clusters')==[(2,)]
    assert client(endpoint,account='111122223334',region=region).list_clusters()['clusterArns']==[]
    api.stop_task(cluster='jobs',task=arn)
    api.delete_service(cluster='jobs',service='app',force=True)
