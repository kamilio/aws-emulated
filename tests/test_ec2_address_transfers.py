import datetime as dt
import os
import sqlite3

from test_ec2_acls import client, failure

SOURCE = '123456789012'
TARGET = '222222222222'


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def expire(database, allocation, field, days):
    timestamp = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).isoformat()
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,?,?) WHERE kind='elastic-ip-transfer' AND id=?", ('$.' + field, timestamp, allocation))


def test_address_transfer_accept_moves_allocation_resets_tags_and_survives_restart(emulator):
    process, endpoint, _ = start(emulator)
    source, target = client(endpoint), client(endpoint, account=TARGET)
    original = source.allocate_address(TagSpecifications=[{'ResourceType': 'elastic-ip', 'Tags': [{'Key': 'owner', 'Value': 'source'}]}])
    offered = source.enable_address_transfer(AllocationId=original['AllocationId'], TransferAccountId=TARGET)['AddressTransfer']
    assert offered['AddressTransferStatus'] == 'pending' and offered['TransferAccountId'] == TARGET
    assert dt.timedelta(days=6, hours=23) < offered['TransferOfferExpirationTimestamp'] - dt.datetime.now(dt.timezone.utc) <= dt.timedelta(days=7)
    assert source.describe_address_transfers(AllocationIds=[original['AllocationId']])['AddressTransfers'] == [offered]
    assert target.describe_address_transfers()['AddressTransfers'] == []
    assert client(endpoint, region='us-west-2').describe_address_transfers()['AddressTransfers'] == []
    failure('InvalidParameterValue', client(endpoint, account='333333333333').accept_address_transfer, Address=original['PublicIp'])
    failure('InvalidParameterValue', client(endpoint, account=TARGET, region='us-west-2').accept_address_transfer, Address=original['PublicIp'])
    process.terminate(); process.wait(timeout=15); start(emulator)
    accepted = target.accept_address_transfer(Address=original['PublicIp'], TagSpecifications=[{'ResourceType': 'elastic-ip', 'Tags': [{'Key': 'owner', 'Value': 'target'}]}])['AddressTransfer']
    assert accepted['AddressTransferStatus'] == 'accepted' and accepted['PublicIp'] == original['PublicIp']
    assert accepted['TransferOfferAcceptedTimestamp'] <= dt.datetime.now(dt.timezone.utc)
    assert accepted['AllocationId'] != original['AllocationId']
    emulator.stop(); start(emulator)
    assert source.describe_addresses()['Addresses'] == []
    address = target.describe_addresses(PublicIps=[original['PublicIp']])['Addresses'][0]
    assert address['AllocationId'] == accepted['AllocationId']
    assert address['Tags'] == [{'Key': 'owner', 'Value': 'target'}]
    assert address['NetworkBorderGroup'] == original['NetworkBorderGroup']
    history = source.describe_address_transfers()['AddressTransfers'][0]
    assert history['AddressTransferStatus'] == 'accepted' and history['AllocationId'] == original['AllocationId']
    failure('InvalidAllocationID.NotFound', source.release_address, AllocationId=original['AllocationId'])
    failure('InvalidParameterValue', target.accept_address_transfer, Address=original['PublicIp'])
    # A second transfer returns the same address without resurrecting old offers or tags.
    target.enable_address_transfer(AllocationId=accepted['AllocationId'], TransferAccountId=SOURCE)
    returned = source.accept_address_transfer(Address=original['PublicIp'])['AddressTransfer']
    assert source.describe_addresses(AllocationIds=[returned['AllocationId']])['Addresses'][0].get('Tags', []) == []
    assert target.describe_addresses()['Addresses'] == []


def test_address_transfer_disable_expiry_and_source_history_retention(emulator):
    _, endpoint, database = start(emulator)
    source, target = client(endpoint), client(endpoint, account=TARGET)
    address = source.allocate_address()
    allocation = address['AllocationId']
    source.enable_address_transfer(AllocationId=allocation, TransferAccountId=TARGET)
    assert source.disable_address_transfer(AllocationId=allocation)['AddressTransfer']['AddressTransferStatus'] == 'disabled'
    failure('InvalidParameterValue', target.accept_address_transfer, Address=address['PublicIp'])
    source.enable_address_transfer(AllocationId=allocation, TransferAccountId=TARGET)
    expire(database, allocation, 'transferOfferExpirationTimestamp', 1)
    assert source.describe_address_transfers()['AddressTransfers'] == []
    failure('InvalidParameterValue', target.accept_address_transfer, Address=address['PublicIp'])
    assert source.describe_addresses()['Addresses'][0]['AllocationId'] == allocation
    source.enable_address_transfer(AllocationId=allocation, TransferAccountId=TARGET)
    target.accept_address_transfer(Address=address['PublicIp'])
    expire(database, allocation, 'transferOfferAcceptedTimestamp', 15)
    assert source.describe_address_transfers()['AddressTransfers'] == []
    assert target.describe_addresses()['Addresses'][0]['PublicIp'] == address['PublicIp']


def test_address_transfer_validation_pagination_and_release_cancels_offer(emulator):
    _, endpoint, _ = start(emulator)
    source, target = client(endpoint), client(endpoint, account=TARGET)
    addresses = [source.allocate_address() for _ in range(6)]
    allocation = addresses[0]['AllocationId']
    for account in [SOURCE, 'abc', '1234']:
        failure('InvalidParameterValue', source.enable_address_transfer, AllocationId=allocation, TransferAccountId=account)
    failure('InvalidAllocationID.NotFound', target.enable_address_transfer, AllocationId=allocation, TransferAccountId=SOURCE)
    failure('InvalidParameterValue', source.disable_address_transfer, AllocationId=allocation)
    for address in addresses:
        source.enable_address_transfer(AllocationId=address['AllocationId'], TransferAccountId=TARGET)
    failure('InvalidParameterValue', source.enable_address_transfer, AllocationId=allocation, TransferAccountId=TARGET)
    page = source.describe_address_transfers(MaxResults=5)
    assert len(page['AddressTransfers']) == 5 and 'NextToken' in page
    last = source.describe_address_transfers(MaxResults=5, NextToken=page['NextToken'])
    assert len(last['AddressTransfers']) == 1 and 'NextToken' not in last
    assert {a['AllocationId'] for a in page['AddressTransfers'] + last['AddressTransfers']} == {a['AllocationId'] for a in addresses}
    failure('InvalidParameterValue', source.describe_address_transfers, NextToken='bad')
    failure('InvalidParameterValue', source.describe_address_transfers, MaxResults=1001)
    source.release_address(AllocationId=allocation)
    failure('InvalidParameterValue', target.accept_address_transfer, Address=addresses[0]['PublicIp'])
    assert source.describe_address_transfers(AllocationIds=[allocation])['AddressTransfers'] == []


def test_associated_address_can_be_offered_but_accept_is_rejected_atomically(emulator):
    _, endpoint, database = start(emulator)
    source, target = client(endpoint), client(endpoint, account=TARGET)
    address = source.allocate_address()
    vpc = source.create_vpc(CidrBlock='10.75.0.0/16')['Vpc']['VpcId']
    subnet = source.create_subnet(VpcId=vpc, CidrBlock='10.75.0.0/24')['Subnet']['SubnetId']
    interface = source.create_network_interface(SubnetId=subnet)['NetworkInterface']
    gateway = source.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    source.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    binding = source.associate_address(AllocationId=address['AllocationId'],
                                       NetworkInterfaceId=interface['NetworkInterfaceId'])
    source.enable_address_transfer(AllocationId=address['AllocationId'], TransferAccountId=TARGET)
    failure('InvalidTransfer.AddressAssociated', target.accept_address_transfer, Address=address['PublicIp'])
    assert target.describe_addresses()['Addresses'] == []
    assert source.describe_address_transfers()['AddressTransfers'][0]['AddressTransferStatus'] == 'pending'
    source.disassociate_address(AssociationId=binding['AssociationId'])
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) SELECT '333333333333',region,kind,id,document FROM ec2_resources WHERE account=? AND kind='elastic-ip' AND id=?", (SOURCE, address['AllocationId']))
    failure('InvalidParameterValue', target.accept_address_transfer, Address=address['PublicIp'])
    assert source.describe_address_transfers()['AddressTransfers'][0]['AddressTransferStatus'] == 'pending'
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM ec2_resources WHERE account='333333333333' AND kind='elastic-ip'")
        db.execute("CREATE TRIGGER fail_transfer BEFORE UPDATE ON ec2_resources WHEN NEW.kind='elastic-ip-transfer' BEGIN SELECT RAISE(ABORT,'history write failed'); END")
    failure('InternalError', target.accept_address_transfer, Address=address['PublicIp'])
    assert source.describe_addresses()['Addresses'][0]['AllocationId'] == address['AllocationId']
    assert target.describe_addresses()['Addresses'] == []
    assert source.describe_address_transfers()['AddressTransfers'][0]['AddressTransferStatus'] == 'pending'
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER fail_transfer")
    assert target.accept_address_transfer(Address=address['PublicIp'])['AddressTransfer']['AddressTransferStatus'] == 'accepted'
