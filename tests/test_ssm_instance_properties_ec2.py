"""Read local EC2 metadata for managed inventory without booting a guest."""
import json
import sqlite3
from datetime import datetime, timezone

from test_ssm import client
from test_ssm_instances import upload


def test_instance_properties_follow_ec2_catalog(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    node = 'i-0123456789abcdef0'
    upload(api, node, tags=[('Name', 'snapshot')])
    instance = dict(instanceId=node, instanceState=dict(name='running', code=16),
                    instanceType='m7g.large', architecture='arm64',
                    placement=dict(availabilityZone='us-east-1b'),
                    launchTime='2026-03-01T00:00:00Z',
                    tagSet=[dict(key='Name', value='current')])
    with sqlite3.connect(database) as db:
        db.execute("""INSERT INTO ec2_resources(account,region,kind,id,document,attributes)
            VALUES('000000000000','us-east-1','instance',?,?,?)""",
                   (node, json.dumps(instance), json.dumps({'runtime': 'eks'})))
    filters = [dict(Key='tag:Name', Values=['current']),
               dict(Key='InstanceState', Values=['running'])]
    row, = api.describe_instance_properties(FiltersWithOperator=filters)['InstanceProperties']
    assert row['Name'] == 'current'
    assert row['InstanceType'] == 'm7g.large'
    assert row['Architecture'] == 'arm64'
    assert row['AvailabilityZone'] == 'us-east-1b'
    assert row['LaunchTime'] == datetime(2026, 3, 1, tzinfo=timezone.utc)
    with sqlite3.connect(database) as db:
        db.execute("""UPDATE ec2_resources SET document=json_set(document,
            '$.instanceState.name','stopped','$.instanceState.code',80)
            WHERE kind='instance' AND id=?""", (node,))
    assert api.describe_instance_properties(FiltersWithOperator=filters)['InstanceProperties'] == []
    row, = api.describe_instance_properties()['InstanceProperties']
    assert row['InstanceState'] == 'stopped'
    other = client(endpoint, region='us-west-2')
    upload(other, node)
    row, = other.describe_instance_properties()['InstanceProperties']
    assert 'InstanceState' not in row and 'LaunchTime' not in row
