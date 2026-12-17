from test_autoscaling import client, network
from test_elbv2 import client as elbv2
from test_instances import ec2_client
from test_launch_templates import error


def test_traffic_sources_share_target_registration_and_pagination(emulator):
    process, endpoint, _ = emulator()
    api, lb = client(endpoint), elbv2(endpoint)
    vpc, subnet, template = network(ec2_client(endpoint))
    targets = [lb.create_target_group(Name=name, Protocol='HTTP', Port=80, VpcId=vpc)
               ['TargetGroups'][0]['TargetGroupArn'] for name in ('first', 'second', 'third')]
    sources = [dict(Identifier=arn, Type='elbv2') for arn in targets]
    group = dict(AutoScalingGroupName='workers')
    config = dict(group, MinSize=0, MaxSize=3, DesiredCapacity=0, VPCZoneIdentifier=subnet,
                  LaunchTemplate={'LaunchTemplateId': template})

    def describe(**kwargs):
        return api.describe_traffic_sources(**group, **kwargs)

    def check(expected):
        current = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
        assert current['TrafficSources'] == expected
        assert current['TargetGroupARNs'] == [item['Identifier'] for item in expected]
        legacy = api.describe_load_balancer_target_groups(**group)['LoadBalancerTargetGroups']
        assert describe()['TrafficSources'] == [
            dict(source, TrafficSource=source['Identifier'], State=old['State'])
            for source, old in zip(expected, legacy, strict=True)]

    api.create_auto_scaling_group(**config, TrafficSources=[sources[0]])
    check(sources[:1])
    api.attach_traffic_sources(**group, TrafficSources=[dict(Identifier=targets[1])])
    api.attach_load_balancer_target_groups(**group, TargetGroupARNs=[targets[2]])
    check(sources)
    first = describe(MaxRecords=1, TrafficSourceType='elbv2')
    assert len(first['TrafficSources']) == 1
    second = describe(NextToken=first['NextToken'], TrafficSourceType='elbv2')
    assert first['TrafficSources'] + second['TrafficSources'] == describe()['TrafficSources']
    assert describe(TrafficSourceType='vpc-lattice')['TrafficSources'] == []
    error('ValidationError', describe, TrafficSourceType='unknown')
    error('ValidationError', client(endpoint, 'us-west-2').describe_traffic_sources, **group)
    process.terminate()
    process.wait(timeout=20)
    emulator()
    check(sources)
    api.detach_traffic_sources(**group, TrafficSources=[sources[1]])
    api.detach_load_balancer_target_groups(**group, TargetGroupARNs=[targets[2]])
    check(sources[:1])
    error('NotImplemented', api.attach_traffic_sources, **group,
          TrafficSources=[sources[1], dict(Type='elb', Identifier='classic')])
    error('ValidationError', api.attach_traffic_sources, **group, TrafficSources=[sources[1]] * 11)
    error('ValidationError', api.attach_traffic_sources, **group,
          TrafficSources=[sources[1], dict(Type='elbv2', Identifier=targets[2] + 'missing')])
    check(sources[:1])
    api.detach_traffic_sources(**group, TrafficSources=sources[:1])
    check([])
