import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_launch_templates import error


def client(endpoint, region='us-east-1', key='test'):
    return boto3.client('route53',endpoint_url=endpoint,region_name=region,aws_access_key_id=key,aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))


def change(api,zone,*entries):
    return api.change_resource_record_sets(HostedZoneId=zone,ChangeBatch={'Changes':[{'Action':action,'ResourceRecordSet':record} for action,record in entries]})


def record(name,kind='A',values=('192.0.2.10',),ttl=60):
    return {'Name':name,'Type':kind,'TTL':ttl,'ResourceRecords':[{'Value':v} for v in values]}


def test_route53_latency_records_regions_updates_aliases_and_rollback(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='latency.test', CallerReference='latency')['HostedZone']['Id']
    east = {**record('app.latency.test'), 'SetIdentifier': 'east', 'Region': 'us-east-1'}
    west = {**record('app.latency.test', values=('192.0.2.20',)), 'SetIdentifier': 'west', 'Region': 'eu-west-1'}
    change(api, zone, ('CREATE', west), ('CREATE', east))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=east['Name'], RecordType='A')['RecordData'] == ['192.0.2.10']
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert {r['Region'] for r in before if 'Region' in r} == {'us-east-1', 'eu-west-1'}
    marker = record('rollback.latency.test')
    invalid = [
        {**east, 'SetIdentifier': 'duplicate'},
        {**east, 'ResourceRecords': [{'Value': '192.0.2.1'}, {'Value': '192.0.2.2'}]},
        {**west, 'Region': 'us-east-1'},
        {**east, 'Region': 'invalid-region'},
        {key: value for key, value in east.items() if key != 'SetIdentifier'},
        {**east, 'Weight': 1},
        {**east, 'Failover': 'PRIMARY'},
        {**east, 'MultiValueAnswer': True},
        {**east, 'CidrRoutingConfig': {'CollectionId': 'missing', 'LocationName': '*'}},
        {**east, 'GeoLocation': {'CountryCode': 'US'}},
        record('app.latency.test'),
    ]
    for entry in invalid:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), ('UPSERT', entry)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', {**east, 'Region': 'us-west-2'})))
    east = {**east, 'ResourceRecords': [{'Value': '192.0.2.30'}]}
    west = {**west, 'Region': 'us-west-2'}
    change(api, zone, ('UPSERT', east), ('UPSERT', west))
    assert next(r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
        if r.get('SetIdentifier') == 'west')['Region'] == 'us-west-2'
    alias = {'Name': 'alias.latency.test', 'Type': 'A', 'SetIdentifier': 'east', 'Region': 'us-east-1',
        'AliasTarget': {'HostedZoneId': zone.split('/')[-1], 'DNSName': east['Name'], 'EvaluateTargetHealth': False}}
    change(api, zone, ('CREATE', alias))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=alias['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=alias['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']
    change(api, zone, ('DELETE', east))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=west['Name'], RecordType='A')['RecordData'] == ['192.0.2.20']
    change(api, zone, ('DELETE', west), ('DELETE', alias))
    api.delete_hosted_zone(Id=zone)


def test_route53_geoproximity_records_bias_validation_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='proximity.test', CallerReference='proximity')['HostedZone']['Id']
    near = {**record('app.proximity.test'), 'SetIdentifier': 'near',
        'GeoProximityLocation': {'Coordinates': {'Latitude': '40', 'Longitude': '-77'}}}
    far = {**record('app.proximity.test', values=('192.0.2.20',)), 'SetIdentifier': 'far',
        'GeoProximityLocation': {'Coordinates': {'Latitude': '41', 'Longitude': '-77'}, 'Bias': 99}}
    change(api, zone, ('CREATE', near), ('CREATE', far))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=near['Name'], RecordType='A')['RecordData'] == ['192.0.2.20']
    far['GeoProximityLocation']['Bias'] = -99
    change(api, zone, ('UPSERT', far))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=near['Name'], RecordType='A')['RecordData'] == ['192.0.2.10']
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert next(r for r in before if r.get('SetIdentifier') == 'far')['GeoProximityLocation'] == far['GeoProximityLocation']
    marker = record('rollback.proximity.test')
    invalid = [
        {**near, 'SetIdentifier': 'duplicate'},
        {**near, 'GeoProximityLocation': {'Coordinates': {'Latitude': '91', 'Longitude': '0'}}},
        {**near, 'GeoProximityLocation': {'Coordinates': {'Latitude': '0', 'Longitude': '-181'}}},
        {**near, 'GeoProximityLocation': {'Coordinates': {'Latitude': 'NaN', 'Longitude': '0'}}},
        {**near, 'GeoProximityLocation': {'AWSRegion': 'invalid-region'}},
        {**near, 'GeoProximityLocation': {'AWSRegion': 'us-east-1', 'Coordinates': {'Latitude': '0', 'Longitude': '0'}}},
        {**near, 'GeoProximityLocation': {'AWSRegion': 'us-east-1', 'Bias': 100}},
        {**near, 'GeoProximityLocation': {'LocalZoneGroup': 'us-east-1-unknown-1'}},
        {key: value for key, value in near.items() if key != 'SetIdentifier'},
        {**near, 'Weight': 1},
        {**near, 'Failover': 'PRIMARY'},
        {**near, 'Region': 'us-east-1'},
        {**near, 'MultiValueAnswer': True},
        {**near, 'GeoLocation': {'CountryCode': 'US'}},
        {**near, 'CidrRoutingConfig': {'CollectionId': 'missing', 'LocationName': '*'}},
        record(near['Name']),
    ]
    for entry in invalid:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), ('UPSERT', entry)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', {**far,
        'GeoProximityLocation': {**far['GeoProximityLocation'], 'Bias': 0}})))
    regional = {**record('region.proximity.test', values=('192.0.2.30',)), 'SetIdentifier': 'region',
        'GeoProximityLocation': {'AWSRegion': 'us-east-1'}}
    alias = {'Name': 'alias.proximity.test', 'Type': 'A', 'SetIdentifier': 'alias',
        'GeoProximityLocation': {'AWSRegion': 'us-east-1'},
        'AliasTarget': {'HostedZoneId': zone.split('/')[-1], 'DNSName': regional['Name'], 'EvaluateTargetHealth': False}}
    change(api, zone, ('CREATE', regional), ('CREATE', alias))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=alias['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=near['Name'], RecordType='A')['RecordData'] == ['192.0.2.10']
    change(api, zone, ('DELETE', near))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=far['Name'], RecordType='A')['RecordData'] == ['192.0.2.20']
    change(api, zone, ('DELETE', far), ('DELETE', alias), ('DELETE', regional))
    api.delete_hosted_zone(Id=zone)


def test_route53_geolocation_specificity_validation_aliases_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='geo.test', CallerReference='geo')['HostedZone']['Id']
    locations = [('default', {'CountryCode': '*'}), ('continent', {'ContinentCode': 'NA'}),
        ('country', {'CountryCode': 'US'}), ('state', {'CountryCode': 'US', 'SubdivisionCode': 'VA'})]
    entries = [{**record('app.geo.test', values=(f'192.0.2.{index + 10}',)),
        'SetIdentifier': identifier, 'GeoLocation': location}
        for index, (identifier, location) in enumerate(locations)]
    change(api, zone, *(('CREATE', entry) for entry in entries))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='app.geo.test', RecordType='A')['RecordData'] == ['192.0.2.13']
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert {r['SetIdentifier']: r['GeoLocation'] for r in before if 'GeoLocation' in r} == dict(locations)
    state = entries[-1]
    marker = record('rollback.geo.test')
    invalid = [
        {**state, 'SetIdentifier': 'duplicate'},
        {**state, 'GeoLocation': {}},
        {**state, 'GeoLocation': {'CountryCode': 'ZZ'}},
        {**state, 'GeoLocation': {'ContinentCode': 'XX'}},
        {**state, 'GeoLocation': {'SubdivisionCode': 'VA'}},
        {**state, 'GeoLocation': {'CountryCode': 'US', 'SubdivisionCode': 'XX'}},
        {**state, 'GeoLocation': {'CountryCode': '*', 'SubdivisionCode': 'VA'}},
        {**state, 'GeoLocation': {'CountryCode': 'US', 'ContinentCode': 'NA'}},
        {key: value for key, value in state.items() if key != 'SetIdentifier'},
        {**state, 'SetIdentifier': 'x' * 129},
        {**state, 'Weight': 1},
        {**state, 'Failover': 'PRIMARY'},
        {**state, 'Region': 'us-east-1'},
        {**state, 'MultiValueAnswer': True},
        {**state, 'GeoProximityLocation': {'AWSRegion': 'us-east-1'}},
        {**state, 'CidrRoutingConfig': {'CollectionId': 'missing', 'LocationName': '*'}},
        {**record('ns.geo.test', 'NS', ('ns.example.test.',)), 'SetIdentifier': 'ns', 'GeoLocation': {'CountryCode': '*'}},
        record(state['Name']),
        {**record(state['Name']), 'SetIdentifier': 'weighted', 'Weight': 1},
    ]
    for entry in invalid:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), ('UPSERT', entry)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', {**state,
        'GeoLocation': {'CountryCode': 'US', 'SubdivisionCode': 'CA'}})))
    state = {**state, 'ResourceRecords': [{'Value': '192.0.2.30'}]}
    entries[-1] = state
    change(api, zone, ('UPSERT', state))
    alias = {'Name': 'alias.geo.test', 'Type': 'A', 'SetIdentifier': 'default',
        'GeoLocation': {'CountryCode': '*'},
        'AliasTarget': {'HostedZoneId': zone.split('/')[-1], 'DNSName': state['Name'], 'EvaluateTargetHealth': False}}
    unmatched = {**record('unmatched.geo.test'), 'SetIdentifier': 'eu', 'GeoLocation': {'ContinentCode': 'EU'}}
    change(api, zone, ('CREATE', alias), ('CREATE', unmatched))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=alias['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName=unmatched['Name'], RecordType='A')
    assert answer['ResponseCode'] == 'NOERROR' and answer['RecordData'] == []
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=alias['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']
    for entry, expected in zip(reversed(entries[1:]), ['192.0.2.12', '192.0.2.11', '192.0.2.10']):
        change(api, zone, ('DELETE', entry))
        assert api.test_dns_answer(HostedZoneId=zone, RecordName='app.geo.test', RecordType='A')['RecordData'] == [expected]
    change(api, zone, ('DELETE', entries[0]), ('DELETE', alias), ('DELETE', unmatched))
    api.delete_hosted_zone(Id=zone)


def test_route53_zones_records_tags_global_scope_restart_and_delete(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    response=api.create_hosted_zone(Name='Example.TEST',CallerReference='first-zone',HostedZoneConfig={'Comment':'local & persistent'})
    zone=response['HostedZone']['Id']
    assert response['HostedZone']['Name']=='example.test.' and response['HostedZone']['ResourceRecordSetCount']==2
    assert response['HostedZone']['Config']=={'PrivateZone':False,'Comment':'local & persistent','HostedZoneTier':'STANDARD'}
    assert len(response['DelegationSet']['NameServers'])==4
    assert response['ResponseMetadata']['HTTPStatusCode']==201
    assert api.get_change(Id=response['ChangeInfo']['Id'])['ChangeInfo']['Status']=='INSYNC'
    api.change_tags_for_resource(ResourceType='hostedzone',ResourceId=zone.split('/')[-1],AddTags=[{'Key':'Environment','Value':'local & test'}])
    assert api.list_tags_for_resource(ResourceType='hostedzone',ResourceId=zone)['ResourceTagSet']['Tags']==[{'Key':'Environment','Value':'local & test'}]
    a=record('www.example.test',values=('192.0.2.10','192.0.2.11'))
    cname=record('alias.example.test','CNAME',('www.example.test.',))
    txt=record('_validation.example.test','TXT',('"first string" "second string"','"literal & <xml>"'))
    response=change(api,zone,('CREATE',a),('CREATE',cname),('CREATE',txt))
    assert api.get_change(Id=response['ChangeInfo']['Id'])['ChangeInfo']['Status']=='INSYNC'
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount']==5
    assert client(endpoint,region='eu-west-1').get_hosted_zone(Id=zone)['HostedZone']['Id']==zone
    other=client(endpoint,key='222222222222')
    error('NoSuchHostedZone',other.get_hosted_zone,Id=zone)
    assert other.list_hosted_zones()['HostedZones']==[]
    rows=[r for p in api.get_paginator('list_resource_record_sets').paginate(HostedZoneId=zone,PaginationConfig={'PageSize':'1'}) for r in p['ResourceRecordSets']]
    assert len(rows)==5 and next(r for r in rows if r['Type']=='TXT')['ResourceRecords']==txt['ResourceRecords']
    error('HostedZoneNotEmpty',api.delete_hosted_zone,Id=zone)
    api.update_hosted_zone_comment(Id=zone,Comment='updated')
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_hosted_zone(Id=zone)['HostedZone']['Config']['Comment']=='updated'
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']==rows
    # Delete matching records with case/trailing-dot and value-order differences.
    a['Name']='WWW.EXAMPLE.TEST.';a['ResourceRecords'].reverse()
    cname['ResourceRecords']=[{'Value':'WWW.EXAMPLE.TEST.'}]
    change(api,zone,('DELETE',a),('DELETE',cname),('DELETE',txt))
    api.delete_hosted_zone(Id=zone)
    with pytest.raises(ClientError) as caught:api.get_hosted_zone(Id=zone)
    assert caught.value.response['Error']['Code']=='NoSuchHostedZone' and caught.value.response['ResponseMetadata']['HTTPStatusCode']==404


def test_route53_batch_rollback_alias_comparison_and_validation(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    zone=api.create_hosted_zone(Name='atomic.test',CallerReference='atomic')['HostedZone']['Id']
    marker=record('marker.atomic.test','TXT',('"must roll back"',))
    existing=record('target.atomic.test')
    alias={'Name':'alias.atomic.test','Type':'A','AliasTarget':{'HostedZoneId':zone.split('/')[-1],'DNSName':'target.atomic.test','EvaluateTargetHealth':False}}
    change(api,zone,('CREATE',existing),('CREATE',alias))
    before=api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    for invalid_record in [record('outside.test'),record('atomic.test','CNAME',('elsewhere.test.',)),record('target.atomic.test','CNAME',('elsewhere.test.',)),record('bad.atomic.test',values=('not-an-ip',))]:
        error('InvalidChangeBatch',lambda:change(api,zone,('CREATE',marker),('CREATE',invalid_record)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']==before
    mismatch={**alias,'AliasTarget':{**alias['AliasTarget'],'EvaluateTargetHealth':True}}
    error('InvalidChangeBatch',lambda:change(api,zone,('CREATE',marker),('DELETE',mismatch)))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']==before
    alias['AliasTarget']['DNSName']='TARGET.ATOMIC.TEST.'
    change(api,zone,('DELETE',alias))
    apex=[r for r in before if r['Type']=='SOA'][0]
    error('InvalidChangeBatch',lambda:change(api,zone,('DELETE',apex)))


def test_route53_hosted_zone_pagination_and_reference_conflicts(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    zones=[api.create_hosted_zone(Name=name,CallerReference=str(i))['HostedZone'] for i,name in enumerate(['example.test','child.example.test','a.test','example.test'])]
    all_zones=[z for page in api.get_paginator('list_hosted_zones').paginate(PaginationConfig={'PageSize':'1'}) for z in page['HostedZones']]
    assert {z['Id'] for z in all_zones}=={z['Id'] for z in zones}
    byname=[];query={'MaxItems':'1'}
    while True:
        page=api.list_hosted_zones_by_name(**query);byname+=page['HostedZones']
        if not page['IsTruncated']:break
        query={'MaxItems':'1','DNSName':page['NextDNSName'],'HostedZoneId':page['NextHostedZoneId']}
    assert [z['Name'] for z in byname]==['a.test.','example.test.','example.test.','child.example.test.']
    error('HostedZoneAlreadyExists',api.create_hosted_zone,Name='different.test',CallerReference='0')
    assert api.get_hosted_zone_count()['HostedZoneCount']==4
    error('InvalidInput',api.list_hosted_zones,Marker='unknown')


@pytest.mark.parametrize('action', ['CREATE', 'UPSERT'])
def test_route53_record_set_value_limit(emulator, action):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='values.test', CallerReference='values')['HostedZone']['Id']
    values = [f'192.0.{i // 256}.{i % 256}' for i in range(401)]
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    error('InvalidChangeBatch', lambda: change(api, zone,
        ('CREATE', record('marker.values.test')),
        (action, record('many.values.test', values=values))))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    change(api, zone, (action, record('many.values.test', values=values[:400])))
    stored = next(r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
        if r['Name'] == 'many.values.test.')
    assert {r['Value'] for r in stored['ResourceRecords']} == set(values[:400])


@pytest.mark.parametrize('action,counts', [('CREATE', [400, 400, 200]), ('UPSERT', [250, 250])])
def test_route53_batch_resource_record_limit(emulator, action, counts):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='count.test', CallerReference='count')['HostedZone']['Id']
    entries = [record(f'r{index}.count.test', values=[f'192.0.{i // 256}.{i % 256}' for i in range(count)])
        for index, count in enumerate(counts)]
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    error('InvalidChangeBatch', lambda: change(api, zone,
        *((action, entry) for entry in entries), ('CREATE', record('extra.count.test'))))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    change(api, zone, *((action, entry) for entry in entries))
    stored = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert sum(len(r['ResourceRecords']) for r in stored if r['Type'] == 'A') == sum(counts)


@pytest.mark.parametrize('action,count', [('CREATE', 128), ('UPSERT', 64)])
def test_route53_batch_value_character_limit(emulator, action, count):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='chars.test', CallerReference='chars')['HostedZone']['Id']
    # Each Value has 250 characters, including its quotation marks.
    values = ['"' + str(i).zfill(248) + '"' for i in range(count)]
    entries = [record(f'r{index}.chars.test', 'TXT', values[index::2]) for index in range(2)]
    oversized = {**entries[-1], 'ResourceRecords': [*entries[-1]['ResourceRecords'][:-1],
        {'Value': entries[-1]['ResourceRecords'][-1]['Value'][:-1] + 'x"'}]}
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    error('InvalidChangeBatch', lambda: change(api, zone, (action, entries[0]), (action, oversized)))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    change(api, zone, *((action, entry) for entry in entries))
    stored = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert sum(len(value['Value']) for r in stored if r['Type'] == 'TXT'
        for value in r['ResourceRecords']) == count * 250


def test_batch_zone_tags_share_lifecycle_storage_and_survive_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zones = [api.create_hosted_zone(Name=f'batch-{index}.example.test', CallerReference=f'batch-{index}')['HostedZone']['Id'] for index in range(3)]
    ids = [zone.rsplit('/', 1)[1] for zone in zones]
    api.change_tags_for_resource(ResourceType='hostedzone', ResourceId=ids[0], AddTags=[{'Key': 'Owner', 'Value': 'local & <xml>'}, {'Key': 'Empty', 'Value': ''}])
    api.change_tags_for_resource(ResourceType='hostedzone', ResourceId=ids[1], AddTags=[{'Key': 'Owner', 'Value': 'second'}])

    def batch():
        response = api.list_tags_for_resources(ResourceType='hostedzone', ResourceIds=[zones[0], ids[1], zones[2]])
        assert response['ResponseMetadata']['HTTPStatusCode'] == 200
        rows = response['ResourceTagSets']
        assert len(rows) == 3
        assert all(row['ResourceType'] == 'hostedzone' for row in rows)
        return {row['ResourceId']: row['Tags'] for row in rows}

    assert batch() == {ids[0]: [{'Key': 'Empty', 'Value': ''}, {'Key': 'Owner', 'Value': 'local & <xml>'}], ids[1]: [{'Key': 'Owner', 'Value': 'second'}], ids[2]: []}
    api.change_tags_for_resource(ResourceType='hostedzone', ResourceId=ids[0], RemoveTagKeys=['Empty'], AddTags=[{'Key': 'Owner', 'Value': 'updated'}])
    api.change_tags_for_resource(ResourceType='hostedzone', ResourceId=ids[1], RemoveTagKeys=['Owner'])
    expected = {ids[0]: [{'Key': 'Owner', 'Value': 'updated'}], ids[1]: [], ids[2]: []}
    assert batch() == expected
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert batch() == expected
    for identifier in ids:
        assert api.list_tags_for_resource(ResourceType='hostedzone', ResourceId=identifier)['ResourceTagSet']['Tags'] == expected[identifier]
    api.delete_hosted_zone(Id=ids[1])
    error('NoSuchHostedZone', api.list_tags_for_resources, ResourceType='hostedzone', ResourceIds=[ids[0], ids[1]])
    assert api.list_tags_for_resources(ResourceType='hostedzone', ResourceIds=[ids[0]])['ResourceTagSets'] == [
        {'ResourceType': 'hostedzone', 'ResourceId': ids[0], 'Tags': expected[ids[0]]}]


def test_batch_zone_tags_validate_request_and_maximum_size(emulator):
    _, endpoint, _ = emulator()
    api = boto3.client('route53', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, parameter_validation=False))
    ids = [api.create_hosted_zone(Name=f'limit-{index}.example.test', CallerReference=f'limit-{index}')['HostedZone']['Id'].rsplit('/', 1)[1] for index in range(10)]
    assert {row['ResourceId'] for row in api.list_tags_for_resources(ResourceType='hostedzone', ResourceIds=ids)['ResourceTagSets']} == set(ids)
    for invalid in [[], [''], ['Z' * 65], ['/invalid/' + ids[0]], ids + [ids[0]]]:
        error('InvalidInput', api.list_tags_for_resources, ResourceType='hostedzone', ResourceIds=invalid)
    error('NoSuchHostedZone', api.list_tags_for_resources, ResourceType='hostedzone', ResourceIds=[ids[0], 'ZMISSING'])
    error('InvalidInput', api.list_tags_for_resources, ResourceType='hostedzone')
    error('InvalidInput', api.list_tags_for_resources, ResourceType='unsupported', ResourceIds=[ids[0]])
    error('NoSuchHealthCheck', api.list_tags_for_resources, ResourceType='healthcheck', ResourceIds=[ids[0]])
    assert len(api.list_tags_for_resources(ResourceType='hostedzone', ResourceIds=ids)['ResourceTagSets']) == 10


@pytest.mark.parametrize('limit', [30, 100])
def test_routed_group_quota_applies_to_final_records(emulator, limit):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='groups.test', CallerReference='groups')['HostedZone']['Id']
    rows = []
    for index in range(limit + 1):
        row = dict(record('app.groups.test', values=(f'192.0.2.{index}',)), SetIdentifier=str(index))
        if limit == 30:
            row['GeoProximityLocation'] = {'Coordinates': {'Latitude': str(index), 'Longitude': '10'}}
        else:
            row['MultiValueAnswer'] = True
        rows.append(row)
    change(api, zone, *(('CREATE', row) for row in rows[:-1]))
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', rows[-1])))
    change(api, zone, ('CREATE', rows[-1]), ('DELETE', rows[0]))
    stored = api.list_resource_record_sets(HostedZoneId=zone, MaxItems='200')['ResourceRecordSets']
    assert {r['SetIdentifier'] for r in stored if r['Type'] == 'A'} == {str(i) for i in range(1, limit + 1)}
