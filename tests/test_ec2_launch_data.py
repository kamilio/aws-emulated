import base64
import json
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_ec2_instance_reservations import seed


@pytest.fixture
def stopped(emulator):
    _, endpoint, database = emulator()
    api, iid, _, _ = seed(endpoint, database)
    interface = {
        'networkInterfaceId': 'eni-0123456789abcdef0',
        'subnetId': 'subnet-0123456789abcdef0',
        'groupSet': [{'groupId': 'sg-0123456789abcdef0', 'groupName': 'launch-data'}],
        'attachment': {'deviceIndex': 0, 'networkCardIndex': 0, 'deleteOnTermination': True,
                       'attachmentId': 'eni-attach-0123456789abcdef0', 'status': 'attached'},
        'privateIpAddress': '10.20.0.10',
        'privateIpAddressesSet': [{'privateIpAddress': '10.20.0.10', 'primary': True},
                                  {'privateIpAddress': '10.20.0.11', 'primary': False}],
        'ipv6AddressesSet': [{'ipv6Address': '2001:db8::10'}],
    }
    volume = {'volumeId': 'vol-0123456789abcdef0', 'size': 24, 'volumeType': 'gp3',
              'iops': 4000, 'throughput': 150, 'encrypted': True,
              'snapshotId': 'snap-0123456789abcdef0'}
    fields = {
        'imageId': 'ami-0123456789abcdef0', 'keyName': 'launch-key', 'ebsOptimized': True,
        'monitoring': {'state': 'enabled'}, 'cpuOptions': {'coreCount': 1, 'threadsPerCore': 2},
        'iamInstanceProfile': {'arn': 'arn:aws:iam::123456789012:instance-profile/launch-data',
                               'id': 'AIPATEST'},
        'metadataOptions': {'state': 'applied', 'httpTokens': 'required', 'httpEndpoint': 'enabled',
                            'httpPutResponseHopLimit': 2, 'instanceMetadataTags': 'enabled'},
        'maintenanceOptions': {'autoRecovery': 'disabled'},
        'networkInterfaceSet': [interface],
        'blockDeviceMapping': [{'deviceName': '/dev/xvda', 'ebs': {
            'volumeId': volume['volumeId'], 'deleteOnTermination': True, 'status': 'attached'}}],
        'tagSet': [{'key': 'Name', 'value': 'source'}, {'key': 'aws:internal', 'value': 'omit'}],
    }
    attrs = {'userData': '#!/bin/sh\necho source\n', 'disableApiTermination': True,
             'disableApiStop': False, 'instanceInitiatedShutdownBehavior': 'stop',
             'cpuCredits': 'standard',
             # Stale launch inputs must not override the current instance.
             'request': {'InstanceType': 't3.nano', 'UserData': 'c3RhbGU='}}
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_patch(document, ?), attributes=? "
                   "WHERE kind='instance' AND id=?", (json.dumps(fields), json.dumps(attrs), iid))
        for kind, key, row in [('network-interface', interface['networkInterfaceId'], interface),
                               ('volume', volume['volumeId'], volume)]:
            db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) "
                       "VALUES ('123456789012','us-east-1',?,?,?)", (kind, key, json.dumps(row)))
    return api, iid, database


def test_launch_data_current_settings_and_template_roundtrip(stopped, emulator):
    api, iid, _ = stopped
    data = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
    assert data['ImageId'] == 'ami-0123456789abcdef0'
    assert data['InstanceType'] == 't3.micro'
    assert data['KeyName'] == 'launch-key'
    assert data['EbsOptimized'] is True
    assert data['UserData'] == base64.b64encode(b'#!/bin/sh\necho source\n').decode()
    assert data['DisableApiTermination'] is True
    assert data['DisableApiStop'] is False
    assert data['InstanceInitiatedShutdownBehavior'] == 'stop'
    assert data['Monitoring'] == {'Enabled': True}
    assert data['CpuOptions'] == {'CoreCount': 1, 'ThreadsPerCore': 2}
    assert data['CreditSpecification'] == {'CpuCredits': 'standard'}
    assert data['IamInstanceProfile'] == {'Arn': 'arn:aws:iam::123456789012:instance-profile/launch-data'}
    assert data['Placement'] == {'AvailabilityZone': 'us-east-1a', 'Tenancy': 'default'}
    assert data['MetadataOptions'] == {'HttpTokens': 'required', 'HttpEndpoint': 'enabled',
                                        'HttpPutResponseHopLimit': 2, 'InstanceMetadataTags': 'enabled'}
    assert data['MaintenanceOptions'] == {'AutoRecovery': 'disabled'}
    assert data['TagSpecifications'] == [{'ResourceType': 'instance',
                                         'Tags': [{'Key': 'Name', 'Value': 'source'}]}]
    assert data['BlockDeviceMappings'] == [{'DeviceName': '/dev/xvda', 'Ebs': {
        'VolumeSize': 24, 'VolumeType': 'gp3', 'Iops': 4000, 'Throughput': 150,
        'Encrypted': True, 'SnapshotId': 'snap-0123456789abcdef0', 'DeleteOnTermination': True}}]
    interface, = data['NetworkInterfaces']
    assert interface['SubnetId'] == 'subnet-0123456789abcdef0'
    assert interface['DeviceIndex'] == 0
    assert interface['NetworkCardIndex'] == 0
    assert interface['DeleteOnTermination'] is True
    assert interface['Groups'] == ['sg-0123456789abcdef0']
    assert 'PrivateIpAddress' not in interface
    assert interface['PrivateIpAddresses'] == [
        {'PrivateIpAddress': '10.20.0.10', 'Primary': True},
        {'PrivateIpAddress': '10.20.0.11', 'Primary': False}]
    assert interface['Ipv6Addresses'] == [{'Ipv6Address': '2001:db8::10'}]
    assert 'NetworkInterfaceId' not in interface
    assert 'SecurityGroupIds' not in data
    tid = api.create_launch_template(LaunchTemplateName='from-instance', LaunchTemplateData=data
                                     )['LaunchTemplate']['LaunchTemplateId']
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        assert api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData'] == data
        version, = api.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions']
        assert version['LaunchTemplateData'] == data


def test_launch_data_follows_live_changes_without_changing_saved_template(stopped, emulator):
    api, iid, _ = stopped
    before = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
    tid = api.create_launch_template(LaunchTemplateName='before-changes', LaunchTemplateData=before
                                     )['LaunchTemplate']['LaunchTemplateId']
    api.modify_instance_attribute(InstanceId=iid, DisableApiTermination={'Value': False})
    api.modify_instance_attribute(InstanceId=iid, DisableApiStop={'Value': True})
    api.modify_instance_attribute(InstanceId=iid, UserData={'Value': b'#!/bin/sh\necho changed\n'})
    api.modify_instance_maintenance_options(InstanceId=iid, AutoRecovery='default')
    api.create_tags(Resources=[iid], Tags=[{'Key': 'Name', 'Value': 'changed'}])
    expected = dict(before, DisableApiTermination=False, DisableApiStop=True,
                    UserData=base64.b64encode(b'#!/bin/sh\necho changed\n').decode(),
                    MaintenanceOptions={'AutoRecovery': 'default'},
                    TagSpecifications=[{'ResourceType': 'instance',
                                        'Tags': [{'Key': 'Name', 'Value': 'changed'}]}])
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        assert api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData'] == expected
        version, = api.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions']
        assert version['LaunchTemplateData'] == before


def test_launch_data_missing_instance_and_account_region_scope(stopped):
    api, iid, _ = stopped
    failure('InvalidInstanceID.NotFound', api.get_launch_template_data,
            InstanceId='i-fffffffffffffffff')
    for other in [client(api.meta.endpoint_url, region='us-west-2'),
                  client(api.meta.endpoint_url, account='999999999999')]:
        failure('InvalidInstanceID.NotFound', other.get_launch_template_data, InstanceId=iid)
    assert api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']['InstanceType'] == 't3.micro'


def test_launch_data_reads_current_volume_and_network_records(stopped, emulator):
    api, iid, database = stopped
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document, '$.size', 40, '$.iops', 5000) "
                   "WHERE kind='volume' AND id='vol-0123456789abcdef0'")
        db.execute("UPDATE ec2_resources SET document=json_set(document, '$.groupSet', json(?), "
                   "'$.privateIpAddressesSet', json(?)) "
                   "WHERE kind='network-interface' AND id='eni-0123456789abcdef0'", (
                       json.dumps([{'groupId': 'sg-fedcba98765432100', 'groupName': 'changed'}]),
                       json.dumps([{'privateIpAddress': '10.20.0.10', 'primary': True}])))
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        data = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
        mapping, = data['BlockDeviceMappings']
        assert mapping['Ebs']['VolumeSize'] == 40
        assert mapping['Ebs']['Iops'] == 5000
        interface, = data['NetworkInterfaces']
        assert interface['Groups'] == ['sg-fedcba98765432100']
        assert interface['PrivateIpAddresses'] == [{'PrivateIpAddress': '10.20.0.10', 'Primary': True}]


def test_private_hostnames_roundtrip_and_invalid_changes(stopped, emulator):
    from test_ec2_instance_reservations import instance

    api, iid, database = stopped
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.privateIpAddress','10.20.0.10') "
                   "WHERE kind='instance' AND id=?", (iid,))
    failure('MissingParameter', api.modify_private_dns_name_options, InstanceId=iid)
    assert api.modify_private_dns_name_options(InstanceId=iid, PrivateDnsHostnameType='resource-name',
        EnableResourceNameDnsARecord=True)['Return']
    api.modify_private_dns_name_options(InstanceId=iid, EnableResourceNameDnsAAAARecord=True)
    expected = dict(HostnameType='resource-name', EnableResourceNameDnsARecord=True,
                    EnableResourceNameDnsAAAARecord=True)
    failure('InvalidParameterValue', api.modify_private_dns_name_options, InstanceId=iid,
            PrivateDnsHostnameType='invalid', EnableResourceNameDnsARecord=False)
    current = instance(api, iid)
    assert current['PrivateDnsNameOptions'] == expected
    assert current['PrivateDnsName'] == iid + '.ec2.internal'
    data = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
    assert data['PrivateDnsNameOptions'] == expected
    failure('InvalidParameterValue', api.create_launch_template, LaunchTemplateName='invalid',
            LaunchTemplateData={'PrivateDnsNameOptions': {'HostnameType': 'invalid'}})
    api.create_launch_template(LaunchTemplateName='hostname', LaunchTemplateData=data)
    emulator.stop()
    emulator()
    version = api.describe_launch_template_versions(LaunchTemplateName='hostname')['LaunchTemplateVersions'][0]
    assert version['LaunchTemplateData'] == data
    api.modify_private_dns_name_options(InstanceId=iid, PrivateDnsHostnameType='ip-name')
    assert instance(api, iid)['PrivateDnsName'] == 'ip-10-20-0-10.ec2.internal'


def test_subnet_private_hostname_options_preserve_unspecified_flags(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    vpc = api.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']
    subnet = api.create_subnet(VpcId=vpc['VpcId'], CidrBlock='10.91.1.0/24')['Subnet']['SubnetId']
    api.modify_subnet_attribute(SubnetId=subnet, PrivateDnsHostnameTypeOnLaunch='resource-name')
    api.modify_subnet_attribute(SubnetId=subnet, EnableResourceNameDnsARecordOnLaunch={'Value': True})
    failure('InvalidParameterValue', api.modify_subnet_attribute, SubnetId=subnet,
            PrivateDnsHostnameTypeOnLaunch='unknown')
    emulator.stop()
    emulator()
    saved = api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['PrivateDnsNameOptionsOnLaunch']
    assert saved == dict(HostnameType='resource-name', EnableResourceNameDnsARecord=True,
                         EnableResourceNameDnsAAAARecord=False)
