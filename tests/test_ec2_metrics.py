import datetime as dt
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
import requests

from test_autoscaling import wait_for
from test_cloudwatch_metrics import client as cloudwatch
from test_instances import AMI, ec2_client, vm_tools
from test_launch_templates import error
from test_discovered_logs import services


def binary(): return os.environ.get('AWS_MOCK_EC2_METRICS_BINARY')


@contextmanager
def guest(emulator, tools, monitoring=True, executable=None, arguments=()):
    qemu, qemu_img, image = tools
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', *arguments, executable=executable or binary())
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.92.0.0/24')['Subnet']['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    security = ec2.create_security_group(GroupName='metrics', Description='Metric test guest', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    instance = ec2.run_instances(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnet, SecurityGroupIds=[security], UserData=Path('tests/terraform/ec2-metrics/user-data.sh').read_text(), Monitoring={'Enabled': monitoring}, MetadataOptions={'HttpEndpoint': 'disabled'})['Instances'][0]
    session = requests.Session(); session.trust_env = False
    try:
        yield process, endpoint, database, ec2, instance, session
    finally:
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']], Force=True)
        ec2.delete_security_group(GroupId=security)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
        session.close()


def ready(session, instance):
    def probe():
        try:
            response = session.get('http://' + instance['PublicIpAddress'] + ':8080', timeout=3)
            if response.status_code == 200: return response.json()
        except requests.RequestException: pass
        return None
    return wait_for(probe, bool, timeout=180)


def points(cw, iid, name, period=60):
    return cw.get_metric_statistics(Namespace='AWS/EC2', MetricName=name, Dimensions=[{'Name': 'InstanceId', 'Value': iid}], StartTime=dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1), EndTime=dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1), Period=period, Statistics=['Average', 'Sum', 'SampleCount', 'Minimum', 'Maximum'])['Datapoints']


def sample(database, iid):
    with sqlite3.connect(database) as db:
        row = db.execute('SELECT document FROM ec2_metric_samples WHERE instance=?', (iid,)).fetchone()
        return json.loads(row[0]) if row else None


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
def test_native_cpu_and_network_metrics_with_imds_disabled_and_crash_recovery(emulator, vm_tools, services, tmp_path, independent):
    selected = binary()
    arguments = ()
    if independent:
        cp, ce, _ = services('cloudwatch')
        selected = os.environ.get('AWS_MOCK_EC2_BINARY')
        if not selected: pytest.skip('Set AWS_MOCK_EC2_BINARY')
        arguments = ('--service-endpoints', str(tmp_path / 'endpoints.json'))
    with guest(emulator, vm_tools, executable=selected, arguments=arguments) as (process, endpoint, database, ec2, instance, session):
        iid = instance['InstanceId']; cw = cloudwatch(ce if independent else endpoint)
        first = ready(session, instance)
        assert instance['Monitoring']['State'] == 'enabled'
        assert instance['MetadataOptions']['HttpEndpoint'] == 'disabled'
        wait_for(lambda: sample(database, iid), lambda value: value and value['boot'] == first['boot'])
        url = 'http://' + instance['PublicIpAddress'] + ':8080'
        assert session.get(url + '/busy', timeout=5).json()['busy']
        started = int(time.time() // 60) * 60 + 60
        for _ in range(4): assert len(session.get(url + '/bytes', timeout=10).content) == 1048576
        assert session.post(url, data=b'y' * (3 * 1048576), timeout=10).json()['received'] == 3 * 1048576
        def loaded():
            return [point for point in points(cw, iid, 'CPUUtilization') if point['Timestamp'].timestamp() >= started and point['Average'] >= 50]
        wait_for(loaded, bool, timeout=160)
        wait_for(lambda: sum(p['Sum'] for p in points(cw, iid, 'NetworkIn')), lambda value: value >= 3 * 1048576)
        wait_for(lambda: sum(p['Sum'] for p in points(cw, iid, 'NetworkOut')), lambda value: value >= 4 * 1048576)
        assert all(0 <= p['Minimum'] <= p['Average'] <= p['Maximum'] <= 100 for p in points(cw, iid, 'CPUUtilization'))
        assert not points(cloudwatch(cw.meta.endpoint_url, region='eu-west-1'), iid, 'CPUUtilization')
        assert not points(cloudwatch(cw.meta.endpoint_url, account='111122223333'), iid, 'CPUUtilization')
        saved = {p['Timestamp']: p for p in points(cw, iid, 'NetworkOut')}
        process.kill(); process.wait(timeout=10); emulator(executable=selected)
        if independent:
            cp.kill(); cp.wait(timeout=10); services('cloudwatch')
        second = ready(session, instance)
        assert second['boot'] != first['boot']
        wait_for(lambda: sample(database, iid), lambda value: value and value['boot'] == second['boot'])
        current = {p['Timestamp']: p for p in points(cw, iid, 'NetworkOut')}
        assert all(current[stamp] == point for stamp, point in saved.items())
        assert not session.get(url + '/idle', timeout=5).json()['busy']
        assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['Monitoring']['State'] == 'enabled'


def test_monitoring_api_batch_rollback_filter_and_private_transport(emulator, vm_tools):
    with guest(emulator, vm_tools, monitoring=False) as (process, endpoint, database, ec2, instance, session):
        iid = instance['InstanceId']
        def state(): return ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['Monitoring']['State']
        assert state() == 'disabled'
        error('NotImplemented', ec2.monitor_instances, InstanceIds=[iid], MetricCategoryIds=['cpu'])
        error('NotImplemented', ec2.run_instances, ImageId=AMI, MinCount=1, MaxCount=1, SubnetId=instance['SubnetId'], Monitoring={'Enabled': True, 'MetricCategoryIds': ['cpu']})
        error('NotImplemented', ec2.create_launch_template, LaunchTemplateName='unsupported-categories', LaunchTemplateData={'Monitoring': {'Enabled': True, 'MetricCategoryIds': ['cpu']}})
        assert not ec2.describe_launch_templates()['LaunchTemplates']
        assert [i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances']] == [iid]
        assert state() == 'disabled'
        error('InvalidInstanceID.NotFound', ec2.monitor_instances, InstanceIds=[iid, 'i-fffffffffffffffff'])
        assert state() == 'disabled'
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_monitor BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.monitoring.state')='enabled' BEGIN SELECT RAISE(FAIL,'monitoring commit failed'); END")
        error('InternalError', ec2.monitor_instances, InstanceIds=[iid])
        assert state() == 'disabled'
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_monitor')
        assert ec2.monitor_instances(InstanceIds=[iid, iid])['InstanceMonitorings'] == [{'InstanceId': iid, 'Monitoring': {'State': 'enabled'}}]
        assert ec2.describe_instances(Filters=[{'Name': 'monitoring-state', 'Values': ['enabled']}])['Reservations'][0]['Instances'][0]['InstanceId'] == iid
        assert not ec2.describe_instances(Filters=[{'Name': 'monitoring-state', 'Values': ['disabled']}])['Reservations']
        with sqlite3.connect(database) as db:
            token = json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?", (iid,)).fetchone()[0])['seedToken']
        route = f'{endpoint}/__aws_mock/ec2/{iid}/{token}/metrics'
        assert session.post(route.replace(token, 'wrong'), json={}).status_code == 404
        assert session.get(route).status_code == 405
        assert session.post(route, data=b'invalid').status_code == 400
        assert session.post(route, data=b'x' * 65537).status_code == 413
        assert ec2.unmonitor_instances(InstanceIds=[iid])['InstanceMonitorings'][0]['Monitoring']['State'] == 'disabled'
        ec2.stop_instances(InstanceIds=[iid], Force=True)
        error('InvalidState', ec2.monitor_instances, InstanceIds=[iid])
        assert session.post(route, json={}).status_code == 404
        process.kill(); process.wait(timeout=10); emulator(executable=binary())
        assert state() == 'disabled'


@pytest.mark.parametrize('initial_metrics', [False, True])
def test_guest_transport_tracks_cloudwatch_module_removal_and_restoration(emulator, vm_tools, initial_metrics):
    reduced = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    if not reduced: pytest.skip('Set AWS_MOCK_EC2_ONLY_BINARY to an EC2 build without CloudWatch')
    with guest(emulator, vm_tools, executable=binary() if initial_metrics else reduced) as (process, endpoint, database, ec2, instance, session):
        iid = instance['InstanceId']
        first = ready(session, instance)
        assert first['collector'] == initial_metrics
        if initial_metrics:
            wait_for(lambda: sample(database, iid), lambda value: value and value['boot'] == first['boot'])
        else:
            with sqlite3.connect(database) as db:
                assert not db.execute("SELECT instance FROM ec2_metric_samples").fetchall()
        # First add collection to an existing guest if it was initially absent.
        if not initial_metrics:
            process.kill(); process.wait(timeout=10)
            process, _, _ = emulator(executable=binary())
            second = ready(session, instance)
            assert second['boot'] != first['boot'] and second['collector']
            wait_for(lambda: sample(database, iid), lambda value: value and value['boot'] == second['boot'])
        wait_for(lambda: sample(database, iid), bool)
        def pending():
            with sqlite3.connect(database) as db:
                return db.execute('SELECT * FROM ec2_metric_buckets WHERE instance=?', (iid,)).fetchall()
        wait_for(pending, bool, timeout=45)
        process.kill(); process.wait(timeout=10)
        saved, buckets = sample(database, iid), pending()
        process, _, _ = emulator(executable=reduced)
        disabled = ready(session, instance)
        assert not disabled['collector']
        assert sample(database, iid) == saved and pending() == buckets
        process.kill(); process.wait(timeout=10)
        emulator(executable=binary())
        restored = ready(session, instance)
        assert restored['boot'] != disabled['boot'] and restored['collector']
        wait_for(lambda: sample(database, iid), lambda value: value and value['boot'] == restored['boot'])
        cw = cloudwatch(endpoint)
        wait_for(lambda: points(cw, iid, 'CPUUtilization'), bool, timeout=100)
        assert all(0 <= p['Average'] <= 100 for p in points(cw, iid, 'CPUUtilization'))
