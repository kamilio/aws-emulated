import concurrent.futures
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, account="test", region="us-east-1"):
    return boto3.client("dynamodb", endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key="test", region_name=region, config=Config(retries={"max_attempts": 0}))


def table(ddb, name="records", kind="S", sort=False, **options):
    schema = [{"AttributeName": "pk", "KeyType": "HASH"}]
    definitions = [{"AttributeName": "pk", "AttributeType": kind}]
    if sort:
        schema.append({"AttributeName": "sk", "KeyType": "RANGE"})
        definitions.append({"AttributeName": "sk", "AttributeType": "N"})
    return ddb.create_table(TableName=name, KeySchema=schema, AttributeDefinitions=definitions, BillingMode="PAY_PER_REQUEST", **options)["TableDescription"]


def test_table_lifecycle_tags_pagination_isolation_and_restart(emulator):
    process, endpoint, database = emulator()
    ddb = client(endpoint)
    original = table(ddb, Tags=[{"Key": "team", "Value": "app"}], DeletionProtectionEnabled=True)
    assert original["TableStatus"] == "ACTIVE"
    with pytest.raises(ClientError) as error:
        table(ddb)
    assert error.value.response["Error"]["Code"] == "ResourceInUseException"
    with pytest.raises(ClientError):
        ddb.delete_table(TableName="records")
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        assert not other.list_tables()["TableNames"]
        with pytest.raises(ClientError):
            other.describe_table(TableName=original["TableArn"])
    ddb.tag_resource(ResourceArn=original["TableArn"], Tags=[{"Key": "env", "Value": "local"}])
    ddb.untag_resource(ResourceArn=original["TableArn"], TagKeys=["team"])
    assert ddb.list_tags_of_resource(ResourceArn=original["TableArn"])["Tags"] == [{"Key": "env", "Value": "local"}]
    table(ddb, "second")
    assert [name for page in ddb.get_paginator("list_tables").paginate(PaginationConfig={"PageSize": 1}) for name in page["TableNames"]] == ["records", "second"]
    ddb.update_table(TableName="records", BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 8}, DeletionProtectionEnabled=False, TableClass="STANDARD_INFREQUENT_ACCESS")
    process.kill()
    process.wait(timeout=10)
    emulator()
    current = ddb.describe_table(TableName="records")["Table"]
    assert current["TableId"] == original["TableId"]
    assert current["ProvisionedThroughput"]["WriteCapacityUnits"] == 8
    assert current["TableClassSummary"]["TableClass"] == "STANDARD_INFREQUENT_ACCESS"
    ddb.delete_table(TableName="records")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM dynamodb_items").fetchone()[0] == 0


def test_typed_items_binary_sets_projection_and_return_values(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb, kind="B", sort=True)
    key = {"pk": {"B": b"\0\xff"}, "sk": {"N": "1.00"}}
    item = {**key, "string": {"S": ""}, "binary": {"B": b""}, "list": {"L": [{"BOOL": True}, {"NULL": True}]}, "map": {"M": {"nested": {"N": "9007199254740993"}}}, "numbers": {"NS": ["1.0", "2.5"]}, "strings": {"SS": ["a", "b"]}, "binaries": {"BS": [b"one", b"two"]}, "field.with.dots": {"S": "literal"}}
    ddb.put_item(TableName="records", Item=item)
    process.kill()
    process.wait(timeout=10)
    emulator()
    current = ddb.get_item(TableName="records", Key=key, ConsistentRead=True)["Item"]
    assert current["sk"] == {"N": "1"}
    assert current["numbers"] == {"NS": ["1", "2.5"]}
    assert current["map"] == item["map"]
    assert current["binary"] == {"B": b""}
    selected = ddb.get_item(TableName="records", Key=key, ProjectionExpression="#literal, #map", ExpressionAttributeNames={"#literal": "field.with.dots", "#map": "map"})["Item"]
    assert selected == {"field.with.dots": {"S": "literal"}, "map": item["map"]}
    old = ddb.put_item(TableName="records", Item={**key, "value": {"S": "replacement"}}, ReturnValues="ALL_OLD")["Attributes"]
    assert old == current
    old = ddb.delete_item(TableName="records", Key=key, ReturnValues="ALL_OLD")["Attributes"]
    assert old["value"] == {"S": "replacement"}
    assert "Item" not in ddb.get_item(TableName="records", Key=key)


def test_atomic_conditional_lock_under_concurrency(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)

    def acquire(index):
        try:
            ddb.put_item(TableName="records", Item={"pk": {"S": "lock"}, "owner": {"N": str(index)}}, ConditionExpression="attribute_not_exists(#key)", ExpressionAttributeNames={"#key": "pk"})
            return index
        except ClientError as error:
            assert error.response["Error"]["Code"] == "ConditionalCheckFailedException"
            return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(acquire, range(12)))
    winners = [result for result in results if result is not None]
    assert len(winners) == 1
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "lock"}})["Item"]["owner"]["N"] == str(winners[0])
    ddb.delete_item(TableName="records", Key={"pk": {"S": "lock"}}, ConditionExpression="attribute_exists(pk)")
    assert acquire(100) == 100


def test_numeric_keys_are_exact_and_normalized(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb, kind="N")
    values = ["9007199254740992", "9007199254740993", "12345678901234567890123456789012345678", "1e-130", "9e125"]
    for number in values:
        ddb.put_item(TableName="records", Item={"pk": {"N": number}, "original": {"S": number}})
    for number in values:
        assert ddb.get_item(TableName="records", Key={"pk": {"N": number}})["Item"]["original"]["S"] == number
    ddb.put_item(TableName="records", Item={"pk": {"N": "1.000"}, "value": {"S": "first"}})
    old = ddb.put_item(TableName="records", Item={"pk": {"N": "1e0"}}, ReturnValues="ALL_OLD")["Attributes"]
    assert old["value"] == {"S": "first"}
    assert ddb.describe_table(TableName="records")["Table"]["ItemCount"] == len(values) + 1
    for invalid in ["1e126", "1e-131", "123456789012345678901234567890123456789", "NaN", "Infinity", "1_0", "1e9223372036854775807"]:
        with pytest.raises(ClientError) as error:
            ddb.put_item(TableName="records", Item={"pk": {"N": invalid}})
        assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.describe_table(TableName="records")["Table"]["ItemCount"] == len(values) + 1


def test_invalid_values_and_keys_leave_previous_item_intact(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    original = {"pk": {"S": "key"}, "value": {"S": "preserved"}}
    ddb.put_item(TableName="records", Item=original)
    for value in [{"S": "x", "N": "1"}, {"NS": ["1", "1.0"]}, {"SS": []}, {"NULL": False}]:
        with pytest.raises(ClientError) as error:
            ddb.put_item(TableName="records", Item={"pk": {"S": "key"}, "value": value})
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert ddb.get_item(TableName="records", Key={"pk": {"S": "key"}})["Item"] == original
    for key in [{"pk": {"S": ""}}, {"pk": {"N": "1"}}, {"pk": {"S": "key"}, "extra": {"S": "x"}}]:
        with pytest.raises(ClientError):
            ddb.get_item(TableName="records", Key=key)


def test_batch_validation_rolls_back_prior_writes_across_tables(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    for name in ["first", "second"]:
        table(ddb, name)
    first = {"PutRequest": {"Item": {"pk": {"S": "new"}}}}
    with pytest.raises(ClientError):
        ddb.batch_write_item(RequestItems={"first": [first], "second": [first, first]})
    for name in ["first", "second"]:
        assert "Item" not in ddb.get_item(TableName=name, Key={"pk": {"S": "new"}})
    assert ddb.batch_write_item(RequestItems={"first": [first], "second": [first]})["UnprocessedItems"] == {}
    result = ddb.batch_get_item(RequestItems={name: {"Keys": [{"pk": {"S": "new"}}, {"pk": {"S": "missing"}}]} for name in ["first", "second"]})
    assert result["UnprocessedKeys"] == {}
    assert result["Responses"] == {name: [{"pk": {"S": "new"}}] for name in ["first", "second"]}
    with pytest.raises(ClientError):
        ddb.batch_write_item(RequestItems={"first": [{"PutRequest": {"Item": {"pk": {"S": str(index)}}}} for index in range(26)]})
    assert ddb.describe_table(TableName="first")["Table"]["ItemCount"] == 1


def test_item_limit_counts_binary_bytes_and_capacity_uses_full_item(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    # Three key bytes plus four attribute-name bytes leaves this many binary bytes.
    payload = b"x" * (409600 - 7)
    item = {"pk": {"S": "k"}, "blob": {"B": payload}}
    result = ddb.put_item(TableName="records", Item=item, ReturnConsumedCapacity="TOTAL")
    assert result["ConsumedCapacity"]["CapacityUnits"] == 400
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "k"}}, ProjectionExpression="pk", ReturnConsumedCapacity="TOTAL")["ConsumedCapacity"]["CapacityUnits"] == 50
    item["blob"]["B"] += b"x"
    with pytest.raises(ClientError):
        ddb.put_item(TableName="records", Item=item)
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "k"}})["Item"]["blob"]["B"] == payload


def test_scan_pages_use_full_item_size_before_projection(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for index in range(4):
        ddb.put_item(TableName="records", Item={"pk": {"S": str(index)}, "blob": {"B": b"x" * 400000}})
    first = ddb.scan(TableName="records", ProjectionExpression="pk")
    assert first["Count"] == first["ScannedCount"] == 2
    assert len(first["Items"]) == 2 and "LastEvaluatedKey" in first
    second = ddb.scan(TableName="records", ProjectionExpression="pk", ExclusiveStartKey=first["LastEvaluatedKey"])
    assert second["Count"] == 2 and "LastEvaluatedKey" not in second
    assert {item["pk"]["S"] for item in first["Items"] + second["Items"]} == {"0", "1", "2", "3"}
    pages = list(ddb.get_paginator("scan").paginate(TableName="records", Select="COUNT", PaginationConfig={"PageSize": 1}))
    assert sum(page["Count"] for page in pages) == 4
    assert all("Items" not in page for page in pages)
    # A deleted cursor item still locates the next page.
    page = ddb.scan(TableName="records", Limit=1, ProjectionExpression="pk")
    ddb.delete_item(TableName="records", Key=page["LastEvaluatedKey"])
    assert sum(page["Count"] for page in ddb.get_paginator("scan").paginate(TableName="records", ExclusiveStartKey=page["LastEvaluatedKey"])) == 3


def test_expression_and_legacy_updates_return_values_and_atomic_failures(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "counter": {"N": "9007199254740993"}, "tags": {"SS": ["one", "two"]}, "obsolete": {"BOOL": True}}
    ddb.put_item(TableName="records", Item=original)
    result = ddb.update_item(TableName="records", Key=key,
        UpdateExpression="SET #literal=:v REMOVE obsolete ADD #counter :one DELETE #tags :removed",
        ExpressionAttributeNames={"#literal": "literal.with.dots", "#counter": "counter", "#tags": "tags"},
        ExpressionAttributeValues={":v": {"S": "new"}, ":one": {"N": "1"}, ":removed": {"SS": ["one"]}}, ReturnValues="ALL_OLD")
    assert result["Attributes"] == original
    changed = ddb.get_item(TableName="records", Key=key)["Item"]
    assert changed == {**key, "counter": {"N": "9007199254740994"}, "tags": {"SS": ["two"]}, "literal.with.dots": {"S": "new"}}
    result = ddb.update_item(TableName="records", Key=key, AttributeUpdates={"counter": {"Action": "ADD", "Value": {"N": "1"}}, "tags": {"Action": "DELETE", "Value": {"SS": ["two"]}}, "literal.with.dots": {"Action": "DELETE"}}, ReturnValues="UPDATED_NEW")
    assert result["Attributes"] == {"counter": {"N": "9007199254740995"}}
    current = ddb.get_item(TableName="records", Key=key)["Item"]
    for updates in [
        {"a": {"Action": "PUT", "Value": {"S": "must roll back"}}, "pk": {"Action": "PUT", "Value": {"S": "other"}}},
        {"counter": {"Action": "ADD", "Value": {"SS": ["wrong type"]}}},
    ]:
        with pytest.raises(ClientError) as error:
            ddb.update_item(TableName="records", Key=key, AttributeUpdates=updates)
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert ddb.get_item(TableName="records", Key=key)["Item"] == current
    with pytest.raises(ClientError) as error:
        ddb.update_item(TableName="records", Key=key, UpdateExpression="SET #counter=:new", ExpressionAttributeNames={"#counter": "counter"}, ExpressionAttributeValues={":new": {"N": "0"}}, ConditionExpression="attribute_not_exists(pk)")
    assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == current


def test_update_creates_item_and_concurrent_adds_do_not_lose_writes(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "counter"}}

    def add(_):
        return ddb.update_item(TableName="records", Key=key, UpdateExpression="ADD #n :one", ExpressionAttributeNames={"#n": "count"}, ExpressionAttributeValues={":one": {"N": "1"}}, ReturnValues="UPDATED_NEW")["Attributes"]["count"]["N"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        values = list(pool.map(add, range(40)))
    assert {int(value) for value in values} == set(range(1, 41))
    assert ddb.get_item(TableName="records", Key=key)["Item"] == {**key, "count": {"N": "40"}}
    result = ddb.update_item(TableName="records", Key=key, AttributeUpdates={"numbers": {"Action": "ADD", "Value": {"NS": ["1.00", "2"]}}}, ReturnValues="ALL_NEW")
    assert result["Attributes"]["numbers"] == {"NS": ["1", "2"]}
    result = ddb.update_item(TableName="records", Key=key, AttributeUpdates={"numbers": {"Action": "ADD", "Value": {"NS": ["1e0", "3"]}}}, ReturnValues="UPDATED_OLD")
    assert result["Attributes"]["numbers"] == {"NS": ["1", "2"]}
    assert set(ddb.get_item(TableName="records", Key=key)["Item"]["numbers"]["NS"]) == {"1", "2", "3"}


def test_wire_checksums_request_ids_and_malformed_json(emulator):
    import requests
    import uuid
    import zlib

    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    ddb.put_item(TableName="records", Item={"pk": {"S": "key"}, "unicode": {"S": "日本語🙂"}, "binary": {"B": b"\0\xff"}})
    headers = {"X-Amz-Target": "DynamoDB_20120810.GetItem", "Content-Type": "application/x-amz-json-1.0"}
    success = requests.post(endpoint, headers=headers, json={"TableName": "records", "Key": {"pk": {"S": "key"}}}, timeout=5)
    missing = requests.post(endpoint, headers=headers, json={"TableName": "missing", "Key": {"pk": {"S": "key"}}}, timeout=5)
    malformed = requests.post(endpoint, headers=headers, data="{", timeout=5)
    for response in [success, missing, malformed]:
        assert int(response.headers["x-amz-crc32"]) == zlib.crc32(response.content)
        uuid.UUID(response.headers["x-amzn-requestid"])
        assert response.headers["content-type"] == "application/x-amz-json-1.0"
    assert success.status_code == 200 and success.json()["Item"]["unicode"]["S"] == "日本語🙂"
    assert missing.status_code == 400 and missing.json()["__type"] == "ResourceNotFoundException"
    assert malformed.status_code == 400 and malformed.json()["__type"] == "SerializationException"
    # These calls exercise boto3's automatic response checksum verification too.
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "key"}})["Item"]["binary"]["B"] == b"\0\xff"


@pytest.mark.parametrize("operation", ["put_item", "update_item", "delete_item"])
def test_condition_failure_option_returns_original_typed_item_without_writing(emulator, operation):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "payload": {"B": b"\x00\xff"}, "document": {"M": {"revision": {"N": "9007199254740993"}}}}
    ddb.put_item(TableName="records", Item=original)
    arguments = {"Item": {**key, "replacement": {"BOOL": True}}} if operation == "put_item" else {"Key": key}
    if operation == "update_item":
        arguments.update(UpdateExpression="SET replacement=:yes", ExpressionAttributeValues={":yes": {"BOOL": True}})
    for option in [None, "NONE", "ALL_OLD"]:
        with pytest.raises(ClientError) as error:
            getattr(ddb, operation)(TableName="records", **arguments, ConditionExpression="attribute_not_exists(pk)", **({"ReturnValuesOnConditionCheckFailure": option} if option else {}))
        assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        if option == "ALL_OLD":
            assert error.value.response["Item"] == original
        else:
            assert "Item" not in error.value.response
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    with pytest.raises(ClientError) as error:
        getattr(ddb, operation)(TableName="records", **arguments, ConditionExpression="attribute_exists(pk)", ReturnValuesOnConditionCheckFailure="INVALID")
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == original


def test_condition_failure_without_existing_item_has_no_item_member(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    with pytest.raises(ClientError) as error:
        ddb.put_item(TableName="records", Item={"pk": {"S": "missing"}}, ConditionExpression="attribute_exists(pk)", ReturnValuesOnConditionCheckFailure="ALL_OLD")
    assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert "Item" not in error.value.response
    assert ddb.scan(TableName="records")["Count"] == 0


def test_describe_limits_reports_default_totals_with_provisioned_tables_and_indexes(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    expected = {'AccountMaxReadCapacityUnits': 80000, 'AccountMaxWriteCapacityUnits': 80000,
                'TableMaxReadCapacityUnits': 40000, 'TableMaxWriteCapacityUnits': 40000}

    def limits(api):
        response = api.describe_limits()
        assert response.pop('ResponseMetadata')['HTTPStatusCode'] == 200
        return response

    assert limits(ddb) == expected
    ddb.create_table(TableName='capacity', BillingMode='PROVISIONED',
        AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}, {'AttributeName': 'group', 'AttributeType': 'S'}],
        KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}],
        ProvisionedThroughput={'ReadCapacityUnits': 5, 'WriteCapacityUnits': 8},
        GlobalSecondaryIndexes=[{'IndexName': 'by-group', 'KeySchema': [{'AttributeName': 'group', 'KeyType': 'HASH'}],
            'Projection': {'ProjectionType': 'ALL'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 3, 'WriteCapacityUnits': 4}}])
    ddb.put_item(TableName='capacity', Item={'pk': {'S': 'one'}, 'group': {'S': 'shared'}})
    assert ddb.query(TableName='capacity', IndexName='by-group',
        KeyConditionExpression='#g = :g', ExpressionAttributeNames={'#g': 'group'},
        ExpressionAttributeValues={':g': {'S': 'shared'}})['Count'] == 1
    ddb.update_table(TableName='capacity', ProvisionedThroughput={'ReadCapacityUnits': 10, 'WriteCapacityUnits': 12},
        GlobalSecondaryIndexUpdates=[{'Update': {'IndexName': 'by-group', 'ProvisionedThroughput': {'ReadCapacityUnits': 6, 'WriteCapacityUnits': 7}}}])
    description = ddb.describe_table(TableName='capacity')['Table']
    assert description['ProvisionedThroughput']['ReadCapacityUnits'] == 10
    assert description['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['WriteCapacityUnits'] == 7
    assert limits(ddb) == expected  # Allocations do not reduce the reported maximum.
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='eu-west-1')]:
        assert limits(other) == expected
        assert other.list_tables()['TableNames'] == []
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert limits(ddb) == expected
    assert ddb.get_item(TableName='capacity', Key={'pk': {'S': 'one'}})['Item']['group'] == {'S': 'shared'}
    ddb.update_table(TableName='capacity', BillingMode='PAY_PER_REQUEST')
    assert limits(ddb) == expected
    ddb.delete_table(TableName='capacity')
    assert limits(ddb) == expected
