import concurrent.futures

from botocore.exceptions import ClientError

from test_cloudfront import client, failure


def test_connection_group_lifecycle_tags_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.list_connection_groups().get('ConnectionGroups', []) == []
    tags = {'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]}
    created = api.create_connection_group(Name='local-group', Tags=tags)
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    doc = created['ConnectionGroup']
    identifier, arn = doc['Id'], doc['Arn']
    assert arn == f'arn:aws:cloudfront::000000000000:connection-group/{identifier}'
    assert doc['Name'] == 'local-group'
    assert doc['Enabled'] is True and doc['Ipv6Enabled'] is True
    assert doc['IsDefault'] is False
    assert doc['RoutingEndpoint']
    assert doc['CreatedTime'] <= doc['LastModifiedTime']
    assert doc['Tags'] == tags
    for lookup in [identifier, doc['Name'], arn]:
        current = api.get_connection_group(Identifier=lookup)
        assert current['ConnectionGroup'] == doc and current['ETag'] == created['ETag']
    current = api.get_connection_group_by_routing_endpoint(RoutingEndpoint=doc['RoutingEndpoint'])
    assert current['ConnectionGroup'] == doc and current['ETag'] == created['ETag']
    assert client(endpoint, region='eu-west-1').get_connection_group(Identifier=identifier)['ConnectionGroup'] == doc
    other = client(endpoint, key='111111111111')
    for lookup in [identifier, doc['Name'], arn]:
        failure('EntityNotFound', other.get_connection_group, Identifier=lookup)
    failure('EntityNotFound', other.get_connection_group_by_routing_endpoint, RoutingEndpoint=doc['RoutingEndpoint'])
    failure('EntityNotFound', other.update_connection_group, Id=identifier, IfMatch=created['ETag'], Enabled=False)
    failure('EntityNotFound', other.delete_connection_group, Id=identifier, IfMatch=created['ETag'])
    assert other.list_connection_groups().get('ConnectionGroups', []) == []
    assert api.list_tags_for_resource(Resource=arn)['Tags'] == tags
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'owner', 'Value': 'native'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.get_connection_group(Identifier=identifier)['ETag'] == created['ETag']
    failure('ResourceNotDisabled', api.delete_connection_group, Id=identifier, IfMatch=created['ETag'])
    updated = api.update_connection_group(Id=identifier, IfMatch=created['ETag'], Enabled=False, Ipv6Enabled=False)
    changed = updated['ConnectionGroup']
    assert updated['ETag'] != created['ETag']
    assert changed['Enabled'] is False and changed['Ipv6Enabled'] is False
    assert changed['CreatedTime'] == doc['CreatedTime']
    assert changed['LastModifiedTime'] >= doc['LastModifiedTime']
    assert changed['RoutingEndpoint'] == doc['RoutingEndpoint']
    assert changed['Tags'] == {'Items': [{'Key': 'owner', 'Value': 'native'}]}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_connection_group(Identifier=arn)['ConnectionGroup'] == changed
    assert api.get_connection_group_by_routing_endpoint(RoutingEndpoint=doc['RoutingEndpoint'])['ETag'] == updated['ETag']
    assert api.list_tags_for_resource(Resource=arn)['Tags'] == changed['Tags']
    failure('InvalidIfMatchVersion', api.delete_connection_group, Id=identifier, IfMatch=created['ETag'])
    assert api.delete_connection_group(Id=identifier, IfMatch=updated['ETag'])['ResponseMetadata']['HTTPStatusCode'] == 204
    for lookup in [identifier, doc['Name'], arn]:
        failure('EntityNotFound', api.get_connection_group, Identifier=lookup)
    failure('EntityNotFound', api.get_connection_group_by_routing_endpoint, RoutingEndpoint=doc['RoutingEndpoint'])
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)
    assert api.list_connection_groups().get('ConnectionGroups', []) == []


def test_connection_group_pagination_validation_and_concurrent_writes(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    first = api.create_connection_group(Name='first')
    identifier = first['ConnectionGroup']['Id']
    failure('EntityAlreadyExists', api.create_connection_group, Name='first')
    failure('EntityNotFound', api.get_connection_group, Identifier='missing')
    failure('EntityNotFound', api.get_connection_group_by_routing_endpoint, RoutingEndpoint='missing.cloudfront.net')
    failure('EntityNotFound', api.update_connection_group, Id='missing', IfMatch=first['ETag'], Enabled=False)
    failure('EntityNotFound', api.delete_connection_group, Id='missing', IfMatch=first['ETag'])
    failure('InvalidIfMatchVersion', api.update_connection_group, Id=identifier, IfMatch='stale', Enabled=False)
    assert api.get_connection_group(Identifier=identifier)['ConnectionGroup'] == first['ConnectionGroup']
    ids = {identifier}
    for name in ['second', 'third']:
        ids.add(api.create_connection_group(Name=name, Enabled=False, Ipv6Enabled=False)['ConnectionGroup']['Id'])
    rows, marker = [], None
    while True:
        page = api.list_connection_groups(MaxItems=1, **({'Marker': marker} if marker else {}))
        assert len(page['ConnectionGroups']) == 1
        rows.extend(page['ConnectionGroups'])
        if not page.get('NextMarker'):
            break
        assert page['NextMarker'] != marker
        marker = page['NextMarker']
    assert len(rows) == 3 and {row['Id'] for row in rows} == ids
    assert all(row['ETag'] for row in rows)
    failure('InvalidArgument', api.list_connection_groups, MaxItems=-1)
    failure('InvalidArgument', api.list_connection_groups, Marker='unknown')

    def update(ipv6):
        try:
            return api.update_connection_group(Id=identifier, IfMatch=first['ETag'], Enabled=False, Ipv6Enabled=ipv6)
        except ClientError as error:
            return error.response

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(update, [False, True]))
    winners = [result for result in results if 'ConnectionGroup' in result]
    failures = [result for result in results if 'Error' in result]
    assert len(winners) == len(failures) == 1
    assert failures[0]['Error']['Code'] == 'InvalidIfMatchVersion'
    current = api.get_connection_group(Identifier=identifier)
    assert current['ETag'] == winners[0]['ETag']
    assert current['ConnectionGroup'] == winners[0]['ConnectionGroup']


def test_connection_group_anycast_filter_dependencies_and_invalid_bindings(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    first = api.create_anycast_ip_list(Name='primary', IpCount=21)
    second = api.create_anycast_ip_list(Name='secondary', IpCount=21)
    first_id, second_id = first['AnycastIpList']['Id'], second['AnycastIpList']['Id']
    groups = [api.create_connection_group(Name=name, AnycastIpListId=first_id, Enabled=False)
              for name in ['one', 'two']]
    unrelated = api.create_connection_group(Name='unrelated', AnycastIpListId=second_id)
    api.create_connection_group(Name='unbound')
    association = {'AnycastIpListId': first_id}
    page = api.list_connection_groups(AssociationFilter=association, MaxItems=1)
    assert len(page['ConnectionGroups']) == 1 and page['NextMarker']
    tail = api.list_connection_groups(AssociationFilter=association, Marker=page['NextMarker'])
    rows = page['ConnectionGroups'] + tail['ConnectionGroups']
    assert not tail.get('NextMarker')
    assert {row['Id'] for row in rows} == {group['ConnectionGroup']['Id'] for group in groups}
    assert all(row['AnycastIpListId'] == first_id for row in rows)
    failure('CannotDeleteEntityWhileInUse', api.delete_anycast_ip_list, Id=first_id, IfMatch=first['ETag'])
    foreign = client(endpoint, key='111111111111')
    for owner, binding in [(api, 'missing'), (foreign, first_id)]:
        failure('EntityNotFound', owner.create_connection_group, Name='invalid-binding', AnycastIpListId=binding)
    assert foreign.list_connection_groups().get('ConnectionGroups', []) == []
    target = groups[0]
    identifier = target['ConnectionGroup']['Id']
    failure('EntityNotFound', api.update_connection_group, Id=identifier, IfMatch=target['ETag'], AnycastIpListId='missing')
    assert api.get_connection_group(Identifier=identifier)['ETag'] == target['ETag']
    moved = api.update_connection_group(Id=identifier, IfMatch=target['ETag'], AnycastIpListId=second_id)
    assert moved['ConnectionGroup']['AnycastIpListId'] == second_id
    assert moved['ConnectionGroup']['Enabled'] is False
    remaining = groups[1]
    api.delete_connection_group(Id=remaining['ConnectionGroup']['Id'], IfMatch=remaining['ETag'])
    assert api.list_connection_groups(AssociationFilter=association).get('ConnectionGroups', []) == []
    api.delete_anycast_ip_list(Id=first_id, IfMatch=first['ETag'])
    second_rows = api.list_connection_groups(AssociationFilter={'AnycastIpListId': second_id})['ConnectionGroups']
    assert {row['Id'] for row in second_rows} == {identifier, unrelated['ConnectionGroup']['Id']}
    failure('CannotDeleteEntityWhileInUse', api.delete_anycast_ip_list, Id=second_id, IfMatch=second['ETag'])


def test_group_pagination_rejects_markers_outside_filter_and_detaches_list(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_anycast_ip_list(Name='addresses', IpCount=3)
    identifier = created['AnycastIpList']['Id']
    bound = api.create_connection_group(Name='bound', AnycastIpListId=identifier)
    other = api.create_connection_group(Name='other')['ConnectionGroup']
    query = {'AssociationFilter': {'AnycastIpListId': identifier}, 'MaxItems': 1}
    failure('InvalidArgument', api.list_connection_groups, **query, Marker=other['Id'])
    failure('EntityNotFound', api.list_connection_groups, AssociationFilter={'AnycastIpListId': 'missing'})
    page = api.list_connection_groups(**query)
    assert [item['Id'] for item in page['ConnectionGroups']] == [bound['ConnectionGroup']['Id']]
    assert 'NextMarker' not in page
    changed = api.update_connection_group(Id=bound['ConnectionGroup']['Id'], IfMatch=bound['ETag'],
                                          AnycastIpListId='')
    assert 'AnycastIpListId' not in changed['ConnectionGroup']
    assert api.list_connection_groups(**query).get('ConnectionGroups', []) == []
    api.delete_anycast_ip_list(Id=identifier, IfMatch=created['ETag'])
