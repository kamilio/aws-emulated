from test_launch_templates import error
from test_ssm import client


def test_ops_metadata_crud_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    metadata = {'environment': {'Value': 'test'}, 'owner': {'Value': 'team'}}
    arn = api.create_ops_metadata(ResourceId='/application/test', Metadata=metadata,
                                  Tags=[{'Key': 'environment', 'Value': 'test'}])['OpsMetadataArn']
    error('OpsMetadataAlreadyExistsException', api.create_ops_metadata, ResourceId='/application/test')
    assert api.get_ops_metadata(OpsMetadataArn=arn)['Metadata'] == metadata
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        assert other.list_ops_metadata()['OpsMetadataList'] == []
        error('OpsMetadataNotFoundException', other.get_ops_metadata, OpsMetadataArn=arn)
        other.create_ops_metadata(ResourceId='/application/test')
    before = api.list_ops_metadata()['OpsMetadataList'][0]
    assert before['ResourceId'] == '/application/test'
    assert before['CreationDate'] and before['LastModifiedUser']
    assert 'Metadata' not in before
    api.update_ops_metadata(OpsMetadataArn=arn, MetadataToUpdate={'owner': {'Value': 'new'}},
                            KeysToDelete=['environment'])
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.get_ops_metadata(OpsMetadataArn=arn)['Metadata'] == {'owner': {'Value': 'new'}}
    after = api.list_ops_metadata()['OpsMetadataList'][0]
    assert after['CreationDate'] == before['CreationDate']
    assert after['LastModifiedDate'] >= before['LastModifiedDate']
    api.delete_ops_metadata(OpsMetadataArn=arn)
    error('OpsMetadataNotFoundException', api.get_ops_metadata, OpsMetadataArn=arn)
    error('OpsMetadataNotFoundException', api.delete_ops_metadata, OpsMetadataArn=arn)
    error('OpsMetadataNotFoundException', api.update_ops_metadata, OpsMetadataArn=arn)
    api.create_ops_metadata(ResourceId='/application/test')


def test_ops_metadata_pages_filters_and_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    metadata = {str(i): {'Value': str(i)} for i in range(5)}
    arns = [api.create_ops_metadata(ResourceId=f'app-{i}', Metadata=metadata)['OpsMetadataArn']
            for i in range(3)]
    page = api.list_ops_metadata(MaxResults=1)
    token = page['NextToken']
    rest = api.list_ops_metadata(MaxResults=2, NextToken=token)
    assert len(rest['OpsMetadataList']) == 2 and 'NextToken' not in rest
    assert {x['OpsMetadataArn'] for x in page['OpsMetadataList'] + rest['OpsMetadataList']} == set(arns)
    selected = api.list_ops_metadata(Filters=[{'Key': 'ResourceId', 'Values': ['app-1']}])
    assert [x['OpsMetadataArn'] for x in selected['OpsMetadataList']] == [arns[1]]
    error('OpsMetadataInvalidArgumentException', api.list_ops_metadata,
          NextToken=token, Filters=[{'Key': 'ResourceId', 'Values': ['app-1']}])
    error('OpsMetadataInvalidArgumentException', client(endpoint, region='us-west-2').list_ops_metadata,
          NextToken=token)
    error('OpsMetadataInvalidArgumentException', api.get_ops_metadata, OpsMetadataArn=arns[0], NextToken=token)
    collected = {}
    args = {'OpsMetadataArn': arns[0], 'MaxResults': 2}
    while True:
        page = api.get_ops_metadata(**args)
        collected.update(page['Metadata'])
        if 'NextToken' not in page:
            break
        args['NextToken'] = page['NextToken']
    assert collected == metadata
    error('OpsMetadataInvalidArgumentException', api.get_ops_metadata,
          OpsMetadataArn=arns[1], NextToken=args['NextToken'])
    error('OpsMetadataInvalidArgumentException', api.list_ops_metadata, NextToken='invalid')


def test_ops_metadata_validation_is_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('OpsMetadataInvalidArgumentException', api.create_ops_metadata, ResourceId='   ')
    error('OpsMetadataInvalidArgumentException', api.create_ops_metadata, ResourceId='app',
          Tags=[{'Key': str(i), 'Value': ''} for i in range(6)])
    error('OpsMetadataInvalidArgumentException', api.list_ops_metadata,
          Filters=[{'Key': 'unsupported', 'Values': ['x']}])
    metadata = {str(i): {'Value': str(i)} for i in range(5)}
    arn = api.create_ops_metadata(ResourceId='app', Metadata=metadata)['OpsMetadataArn']
    error('OpsMetadataKeyLimitExceededException', api.update_ops_metadata, OpsMetadataArn=arn,
          MetadataToUpdate={'extra': {'Value': 'x'}})
    error('OpsMetadataInvalidArgumentException', api.update_ops_metadata, OpsMetadataArn=arn,
          MetadataToUpdate={'0': {'Value': 'x'}}, KeysToDelete=['0'])
    error('OpsMetadataInvalidArgumentException', api.update_ops_metadata, OpsMetadataArn=arn,
          MetadataToUpdate={'bad': {'Value': 'x' * 4097}}, KeysToDelete=['0'])
    assert api.get_ops_metadata(OpsMetadataArn=arn)['Metadata'] == metadata
    api.update_ops_metadata(OpsMetadataArn=arn, KeysToDelete=list(metadata))
    assert api.get_ops_metadata(OpsMetadataArn=arn)['Metadata'] == {}
