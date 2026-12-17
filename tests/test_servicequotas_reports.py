import json
import sqlite3
from collections import Counter

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def test_measured_usage_snapshot_pagination_restart_and_expiry(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint, 'service-quotas')
    ec2 = client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.80.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.80.0.0/24')['Subnet']['SubnetId']
    nat = ec2.create_nat_gateway(SubnetId=subnet, ConnectivityType='private')['NatGateway']['NatGatewayId']
    vpcs = len(ec2.describe_vpcs()['Vpcs'])
    busiest = max(Counter(s['VpcId'] for s in ec2.describe_subnets()['Subnets']).values())
    quota = dict(ServiceCode='vpc', QuotaCode='L-F678F1CE')
    arn = api.get_service_quota(**quota)['Quota']['QuotaArn']
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO servicequotas_quotas(account,region,service,quota,value) VALUES(?, 'us-east-1','vpc','L-F678F1CE',10)", (arn.split(':')[4],))
    assert api.get_service_quota(**quota)['Quota']['Value'] == 10
    report = api.start_quota_utilization_report()
    assert report['Status'] == 'PENDING'
    rid = report['ReportId']
    ec2.delete_nat_gateway(NatGatewayId=nat)
    first = api.get_quota_utilization_report(ReportId=rid, MaxResults=1)
    assert first['TotalCount'] == 4 and first['Status'] == 'COMPLETED'
    process.kill()
    process.wait(timeout=10)
    emulator()
    rest = api.get_quota_utilization_report(ReportId=rid, NextToken=first['NextToken'], MaxResults=1000)
    assert 'NextToken' not in rest and rest['GeneratedAt'] == first['GeneratedAt']
    rows = first['Quotas'] + rest['Quotas']
    assert len(rows) == 4 and rows == sorted(rows, key=lambda q: -q['Utilization'])
    values = {q['QuotaCode']: q for q in rows}
    assert values['L-F678F1CE']['DefaultValue'] == 5
    assert values['L-F678F1CE']['AppliedValue'] == 10
    assert values['L-F678F1CE']['Utilization'] == 10 * vpcs
    assert values['L-407747CB']['Utilization'] == busiest / 2
    assert values['L-FE5A380F']['Utilization'] == 20
    assert values['L-1216C47A']['Utilization'] == 0
    new = api.start_quota_utilization_report()['ReportId']
    latest = api.get_quota_utilization_report(ReportId=new)['Quotas']
    assert next(q for q in latest if q['QuotaCode'] == 'L-FE5A380F')['Utilization'] == 0
    with pytest.raises(ClientError, match='InvalidPaginationTokenException'):
        api.get_quota_utilization_report(ReportId=new, NextToken=first['NextToken'])
    for scope in [dict(account='123456789012'), dict(region='us-west-2')]:
        with pytest.raises(ClientError, match='NoSuchResourceException'):
            client(endpoint, 'service-quotas', **scope).get_quota_utilization_report(ReportId=rid)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE servicequotas_reports SET generated=generated-900 WHERE id=?', (rid,))
    with pytest.raises(ClientError, match='NoSuchResourceException'):
        api.get_quota_utilization_report(ReportId=rid)


def test_standard_vcpu_report_excludes_spot_stopped_and_specialized_instances(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'service-quotas')
    quota = api.get_service_quota(ServiceCode='ec2', QuotaCode='L-1216C47A')['Quota']
    account = quota['QuotaArn'].split(':')[4]
    # Seed inventory without booting a VM.
    with sqlite3.connect(database) as db:
        for i, overrides in enumerate([{}, {'instanceLifecycle': 'spot'},
                                       {'instanceState': {'name': 'stopped'}}, {'instanceType': 'g5.xlarge'}]):
            doc = dict(instanceType='m5.xlarge', instanceState={'name': 'running'},
                       cpuOptions={'coreCount': 2, 'threadsPerCore': 2})
            doc.update(overrides)
            db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES(?,'us-east-1','instance',?,?)",
                       (account, f'i-{i:017}', json.dumps(doc)))
    rid = api.start_quota_utilization_report()['ReportId']
    rows = api.get_quota_utilization_report(ReportId=rid)['Quotas']
    standard = next(q for q in rows if q['QuotaCode'] == quota['QuotaCode'])
    assert standard['AppliedValue'] == quota['Value']
    assert standard['Utilization'] == pytest.approx(400 / quota['Value'])
