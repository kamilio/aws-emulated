"""ELB capacity reservations use the actual load balancer zone set."""
import datetime as dt
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_autoscaling import wait_for
from test_cloudwatch_metrics import client as cloudwatch
from test_elbv2 import client, network
from test_instances import ec2_client


@pytest.mark.parametrize('kind,minimum,namespace', [
    ('application', 100, 'AWS/ApplicationELB'), ('network', 5500, 'AWS/NetworkELB')])
def test_reservation_lifecycle_metrics_decrease_budget_and_restart(emulator, kind, minimum, namespace):
    process, endpoint, state = emulator()
    ec2, api, cw = ec2_client(endpoint), client(endpoint), cloudwatch(endpoint)
    vpc, subnets = network(ec2)
    lb = api.create_load_balancer(Name='capacity', Type=kind, Subnets=subnets)['LoadBalancers'][0]
    arn = lb['LoadBalancerArn']

    def describe():
        return api.describe_capacity_reservation(LoadBalancerArn=arn)

    def reserve(units):
        return api.modify_capacity_reservation(LoadBalancerArn=arn,
            MinimumLoadBalancerCapacity={'CapacityUnits': units})

    assert describe()['DecreaseRequestsRemaining'] == 2
    with pytest.raises(ClientError, match='InvalidConfigurationRequest'):
        reserve(minimum - 1)
    for fields in [{}, {'ResetCapacityReservation': False},
                   {'ResetCapacityReservation': True, 'MinimumLoadBalancerCapacity': {'CapacityUnits': 6000}}]:
        with pytest.raises(ClientError, match='InvalidConfigurationRequest'):
            api.modify_capacity_reservation(LoadBalancerArn=arn, **fields)
    assert 'MinimumLoadBalancerCapacity' not in describe()
    result = reserve(6000)
    assert result['MinimumLoadBalancerCapacity']['CapacityUnits'] == 6000
    assert result['LastModifiedTime'] == describe()['LastModifiedTime']
    zones = result['CapacityReservationState']
    assert {z['AvailabilityZone'] for z in zones} == {'us-east-1a', 'us-east-1b'}
    assert all(z['State']['Code'] == 'provisioned' and z['EffectiveCapacityUnits'] == 3000 for z in zones)
    for other in [client(endpoint, region='us-west-2'), client(endpoint, key='222222222222')]:
        with pytest.raises(ClientError, match='LoadBalancerNotFound'):
            other.describe_capacity_reservation(LoadBalancerArn=arn)

    def metrics():
        now = dt.datetime.now(dt.timezone.utc)
        return cw.get_metric_statistics(Namespace=namespace, MetricName='ReservedLCUs',
            Dimensions=[{'Name': 'LoadBalancer', 'Value': arn.split(':loadbalancer/')[1]}],
            StartTime=now-dt.timedelta(minutes=3), EndTime=now+dt.timedelta(minutes=1),
            Period=60, Statistics=['Sum', 'SampleCount'])['Datapoints']

    points = wait_for(metrics, bool)
    assert all(p['Sum'] == 100 and p['SampleCount'] == 1 for p in points)
    assert reserve(5900)['DecreaseRequestsRemaining'] == 1
    assert reserve(5900)['DecreaseRequestsRemaining'] == 1
    assert reserve(6500)['DecreaseRequestsRemaining'] == 1
    assert reserve(5800)['DecreaseRequestsRemaining'] == 0
    process.kill()
    process.wait(timeout=10)
    emulator()
    with pytest.raises(ClientError, match='CapacityDecreaseRequestLimitExceeded'):
        reserve(5700)
    assert describe()['MinimumLoadBalancerCapacity']['CapacityUnits'] == 5800
    assert all(p['SampleCount'] == 1 for p in metrics())
    with sqlite3.connect(state) as db:
        db.execute("UPDATE elbv2_resources SET internal=json_set(internal,'$.capacity.day',0) WHERE arn=?", (arn,))
    assert describe()['DecreaseRequestsRemaining'] == 2
    assert reserve(minimum)['DecreaseRequestsRemaining'] == 1
    extra = ec2.create_subnet(VpcId=vpc, CidrBlock='10.83.2.0/24', AvailabilityZone='us-east-1c')['Subnet']['SubnetId']
    if kind == 'network':
        with pytest.raises(ClientError, match='InvalidConfigurationRequest'):
            api.set_subnets(LoadBalancerArn=arn, Subnets=subnets + [extra])
        assert len(describe()['CapacityReservationState']) == 2
        reserve(9000)
    api.set_subnets(LoadBalancerArn=arn, Subnets=subnets + [extra])
    zones = describe()['CapacityReservationState']
    assert len(zones) == 3
    assert sum(z['EffectiveCapacityUnits'] for z in zones) == pytest.approx(9000 if kind == 'network' else minimum)
    api.modify_capacity_reservation(LoadBalancerArn=arn, ResetCapacityReservation=True)
    assert 'MinimumLoadBalancerCapacity' not in describe()
    assert not describe().get('CapacityReservationState')
    api.delete_load_balancer(LoadBalancerArn=arn)
    with pytest.raises(ClientError, match='LoadBalancerNotFound'):
        describe()
