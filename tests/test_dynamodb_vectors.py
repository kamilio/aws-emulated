import math

import pytest
from botocore.exceptions import ClientError
from test_dynamodb import client


def vector(*numbers):
    return [{'N': str(n)} for n in numbers]


def index(name='embedding', distance='COSINE', projection='ALL', schema=None):
    value = {'IndexName': name, 'VectorAttribute': {'AttributeName': 'vec'}, 'Dimensions': 2, 'DistanceFunction': distance, 'Projection': {'ProjectionType': projection}}
    if schema is not None:
        value['SearchSchema'] = schema
    return value


def table(api, indexes=None, definitions=None):
    args = {'TableName': 'vectors', 'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}], 'AttributeDefinitions': [{'AttributeName': 'pk', 'AttributeType': 'S'}, *(definitions or [])], 'BillingMode': 'PAY_PER_REQUEST'}
    if indexes is not None:
        args['VectorIndexes'] = indexes
    return api.create_table(**args)


def put(api, key, values, **attributes):
    api.put_item(TableName='vectors', Item={'pk': {'S': key}, 'vec': {'L': vector(*values)}, **attributes})


def search(api, name='embedding', **args):
    return api.search_vectors(TableName='vectors', IndexName=name, SearchVector=vector(1, 0), TopK=10, **args)


def keys(response):
    return [result['Item']['pk']['S'] for result in response['SearchResults']]


@pytest.mark.parametrize('distance,expected,scores', [('COSINE', ['a', 'b', 'c', 'd'], [0, 0, 1, 2]), ('EUCLIDEAN', ['a', 'c', 'd', 'b'], [0, math.sqrt(2), 2, 9]), ('DOT_PRODUCT', ['b', 'a', 'c', 'd'], [10, 1, 0, -1])])
def test_vector_exact_distances_and_default_projection(emulator, distance, expected, scores):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    table(api, [index(distance=distance)])
    for key, values in [('a', [1, 0]), ('b', [10, 0]), ('c', [0, 1]), ('d', [-1, 0])]:
        put(api, key, values)
    result = search(api, ReturnConsumedCapacity='TOTAL')
    assert keys(result) == expected
    assert [r['Score'] for r in result['SearchResults']] == pytest.approx(scores)
    assert all('vec' not in r['Item'] for r in result['SearchResults'])
    assert result['ConsumedCapacity']['VectorSearchRequestBytes'] > 0
    assert search(api, ProjectionExpression='pk, vec')['SearchResults'][0]['Item']['vec']['L']
    assert api.describe_table(TableName='vectors')['Table']['VectorIndexes'][0]['ItemCount'] == 4


def test_vector_backfill_mutation_transactions_restart_delete_and_account_scope(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    table(api)
    put(api, 'before', [1, 0])
    api.put_item(TableName='vectors', Item={'pk': {'S': 'unindexed'}})
    api.update_table(TableName='vectors', VectorIndexUpdates=[{'Create': index()}])
    assert keys(search(api)) == ['before']
    api.update_item(TableName='vectors', Key={'pk': {'S': 'before'}}, UpdateExpression='SET vec = :v', ExpressionAttributeValues={':v': {'L': vector(-1, 0)}})
    api.batch_write_item(RequestItems={'vectors': [{'PutRequest': {'Item': {'pk': {'S': 'batch'}, 'vec': {'L': vector(1, 0)}}}}]})
    assert keys(search(api)) == ['batch', 'before']
    api.transact_write_items(TransactItems=[{'Delete': {'TableName': 'vectors', 'Key': {'pk': {'S': 'batch'}}}}, {'Put': {'TableName': 'vectors', 'Item': {'pk': {'S': 'transaction'}, 'vec': {'L': vector(0, 1)}}}}])
    assert keys(search(api)) == ['transaction', 'before']
    with pytest.raises(ClientError):
        api.transact_write_items(TransactItems=[{'Delete': {'TableName': 'vectors', 'Key': {'pk': {'S': 'before'}}}}, {'Put': {'TableName': 'vectors', 'Item': {'pk': {'S': 'bad'}, 'vec': {'L': vector(1)}}}}])
    assert keys(search(api)) == ['transaction', 'before']
    process.kill(); process.wait(timeout=10); emulator()
    assert keys(search(api)) == ['transaction', 'before']
    api.update_item(TableName='vectors', Key={'pk': {'S': 'transaction'}}, UpdateExpression='REMOVE vec')
    assert keys(search(api)) == ['before']
    for other in [client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')]:
        with pytest.raises(ClientError):
            search(other)
    api.update_table(TableName='vectors', VectorIndexUpdates=[{'Delete': {'IndexName': 'embedding'}}])
    with pytest.raises(ClientError):
        search(api)
    api.update_table(TableName='vectors', VectorIndexUpdates=[{'Create': index(distance='EUCLIDEAN')}])
    assert keys(search(api)) == ['before']


def test_vector_schema_filters_projection_f32_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    schema = [{'AttributeName': 'tenant', 'SearchSchemaElementType': 'HASH'}, {'AttributeName': 'price', 'SearchSchemaElementType': 'INLINE_FILTER'}]
    table(api, [index(projection='KEYS_ONLY', schema=schema)], [{'AttributeName': 'tenant', 'AttributeType': 'S'}, {'AttributeName': 'price', 'AttributeType': 'N'}])
    put(api, 'a', [1.00000000001, 0], tenant={'S': 'one'}, price={'N': '10'}, hidden={'S': 'secret'})
    put(api, 'b', [0, 1], tenant={'S': 'one'}, price={'N': '20'})
    put(api, 'other', [1, 0], tenant={'S': 'two'}, price={'N': '10'})
    put(api, 'missing-hash', [1, 0])
    args = {'SearchConditionExpression': 'tenant = :tenant AND price BETWEEN :lo AND :hi', 'ExpressionAttributeValues': {':tenant': {'S': 'one'}, ':lo': {'N': '5'}, ':hi': {'N': '15'}}}
    result = search(api, **args)
    assert keys(result) == ['a']
    assert 'hidden' not in result['SearchResults'][0]['Item']
    result = search(api, ProjectionExpression='pk, vec', **args)
    assert result['SearchResults'][0]['Item']['vec']['L'][0] == {'N': '1'}
    with pytest.raises(ClientError):
        search(api, ProjectionExpression='hidden', **args)
    with pytest.raises(ClientError):
        search(api)
    for expression in ['tenant <> :tenant', 'tenant = :tenant OR price = :lo', 'tenant = :tenant AND hidden = :lo']:
        with pytest.raises(ClientError):
            search(api, SearchConditionExpression=expression, ExpressionAttributeValues={':tenant': {'S': 'one'}, ':lo': {'N': '5'}})
    for values in [[1], [0, 0], [1e39, 1]]:
        with pytest.raises(ClientError):
            put(api, 'bad', values)
    with pytest.raises(ClientError):
        put(api, 'bad', [1, 0], tenant={'N': '1'})
    with pytest.raises(ClientError):
        api.update_table(TableName='vectors', BillingMode='PROVISIONED', ProvisionedThroughput={'ReadCapacityUnits': 1, 'WriteCapacityUnits': 1})
    with pytest.raises(ClientError):
        api.search_vectors(TableName='vectors', IndexName='embedding', SearchVector=vector(1, 0), TopK=101, **args)
    assert api.describe_table(TableName='vectors')['Table']['VectorIndexes'][0]['ItemCount'] == 3
