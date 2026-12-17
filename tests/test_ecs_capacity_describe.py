import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start


def names(response):
    return [p['name'] for p in response['capacityProviders']]


def test_describe_builtin_capacity_providers_pagination_names_arns_and_failures(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    response = api.describe_capacity_providers()
    assert names(response) == ['FARGATE', 'FARGATE_SPOT'] and response['failures'] == []
    assert all(p['status'] == 'ACTIVE' and p['type'] == p['name'] and 'tags' not in p for p in response['capacityProviders'])
    page = api.describe_capacity_providers(maxResults=1, include=['TAGS'])
    assert names(page) == ['FARGATE'] and page['capacityProviders'][0]['tags'] == []
    following = api.describe_capacity_providers(maxResults=1, include=['TAGS'], nextToken=page['nextToken'])
    assert names(following) == ['FARGATE_SPOT'] and 'nextToken' not in following
    arn = response['capacityProviders'][0]['capacityProviderArn']
    assert names(api.describe_capacity_providers(capacityProviders=[arn, 'FARGATE'])) == ['FARGATE']
    result = api.describe_capacity_providers(capacityProviders=['missing', 'FARGATE_SPOT'])
    assert names(result) == ['FARGATE_SPOT'] and result['failures'] == [{'arn': 'missing', 'reason': 'MISSING'}]
    assert names(api.describe_capacity_providers(capacityProviders=[])) == ['FARGATE', 'FARGATE_SPOT']
    assert client(endpoint, account='111111111111').describe_capacity_providers(capacityProviders=[arn])['capacityProviders'] == []
    assert client(endpoint, region='eu-west-1').describe_capacity_providers(capacityProviders=[arn])['capacityProviders'] == []
    for kwargs in [dict(maxResults=0), dict(maxResults=11), dict(include=['bad']), dict(nextToken='bad'), dict(nextToken=page['nextToken'], capacityProviders=['FARGATE']), dict(capacityProviders=['FARGATE'] * 101)]:
        with pytest.raises(ClientError): api.describe_capacity_providers(**kwargs)


def test_cluster_associations_filter_real_configuration_and_survive_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    cluster = api.create_cluster(clusterName='jobs', capacityProviders=['FARGATE'], defaultCapacityProviderStrategy=[{'capacityProvider': 'FARGATE', 'weight': 1}])['cluster']
    assert names(api.describe_capacity_providers(cluster='jobs')) == ['FARGATE']
    assert names(api.describe_capacity_providers(cluster=cluster['clusterArn'], capacityProviders=['FARGATE_SPOT'])) == []
    api.put_cluster_capacity_providers(cluster='jobs', capacityProviders=['FARGATE_SPOT'], defaultCapacityProviderStrategy=[{'capacityProvider': 'FARGATE_SPOT', 'weight': 1}])
    assert names(api.describe_capacity_providers(cluster='jobs')) == ['FARGATE_SPOT']
    process.kill(); process.wait(timeout=15); start(emulator)
    assert names(api.describe_capacity_providers(cluster='jobs')) == ['FARGATE_SPOT']
    api.create_cluster(clusterName='empty')
    assert names(api.describe_capacity_providers(cluster='empty')) == []
    with pytest.raises(ClientError): api.describe_capacity_providers(cluster='missing')
    provider = api.create_capacity_provider(name='custom', autoScalingGroupProvider={'autoScalingGroupArn': 'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:fixture:autoScalingGroupName/custom'})['capacityProvider']
    assert provider['type'] == 'EC2_AUTOSCALING' and provider['status'] == 'ACTIVE'
    assert names(api.describe_capacity_providers(cluster='empty')) == []
    api.put_cluster_capacity_providers(cluster='empty', capacityProviders=['custom'], defaultCapacityProviderStrategy=[])
    assert names(api.describe_capacity_providers(cluster='empty')) == ['custom']
    assert names(api.describe_capacity_providers(cluster='jobs')) == ['FARGATE_SPOT']
