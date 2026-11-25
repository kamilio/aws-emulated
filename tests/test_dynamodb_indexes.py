import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


def indexed_table(ddb):
    return ddb.create_table(TableName="records", BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        AttributeDefinitions=[{"AttributeName": name, "AttributeType": kind} for name, kind in [("pk", "S"), ("sk", "N"), ("bucket", "S"), ("rank", "N"), ("local", "N")]],
        GlobalSecondaryIndexes=[{"IndexName": "by-group", "KeySchema": [{"AttributeName": "bucket", "KeyType": "HASH"}, {"AttributeName": "rank", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["payload"]}}],
        LocalSecondaryIndexes=[{"IndexName": "by-local", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "local", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}])["TableDescription"]


def query(ddb, group="group", **options):
    return ddb.query(TableName="records", IndexName="by-group", KeyConditionExpression="#bucket=:group", ExpressionAttributeNames={"#bucket": "bucket"}, ExpressionAttributeValues={":group": {"S": group}}, **options)


def test_sparse_index_projections_duplicate_keys_and_restart(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    indexed_table(ddb)
    for index in range(4):
        ddb.put_item(TableName="records", Item={"pk": {"S": "p"}, "sk": {"N": str(index)}, "bucket": {"S": "group"}, "rank": {"N": "1"}, "local": {"N": str(4 - index)}, "payload": {"S": str(index)}, "hidden": {"S": "not projected"}})
    ddb.put_item(TableName="records", Item={"pk": {"S": "p"}, "sk": {"N": "99"}, "bucket": {"S": "group"}})
    for forward in [True, False]:
        collected = []
        options = {"Limit": 1, "ScanIndexForward": forward}
        while True:
            result = query(ddb, **options)
            collected += result["Items"]
            if "LastEvaluatedKey" not in result:
                break
            assert set(result["LastEvaluatedKey"]) == {"pk", "sk", "bucket", "rank"}
            options["ExclusiveStartKey"] = result["LastEvaluatedKey"]
        assert {item["sk"]["N"] for item in collected} == {"0", "1", "2", "3"}
        assert len(collected) == 4
        assert all(set(item) == {"pk", "sk", "bucket", "rank", "payload"} for item in collected)
    with pytest.raises(ClientError):
        query(ddb, ConsistentRead=True)
    for options in [{"Select": "ALL_ATTRIBUTES"}, {"ProjectionExpression": "hidden"}]:
        with pytest.raises(ClientError):
            query(ddb, **options)
    local = dict(TableName="records", IndexName="by-local", KeyConditionExpression="pk=:pk", ExpressionAttributeValues={":pk": {"S": "p"}}, ConsistentRead=True)
    result = ddb.query(**local)
    assert [item["sk"]["N"] for item in result["Items"]] == ["3", "2", "1", "0"]
    assert all(set(item) == {"pk", "sk", "local"} for item in result["Items"])
    assert all(item["hidden"] == {"S": "not projected"} for item in ddb.query(**local, Select="ALL_ATTRIBUTES")["Items"])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert query(ddb)["Count"] == 4
    description = ddb.describe_table(TableName="records")["Table"]
    assert description["GlobalSecondaryIndexes"][0]["ItemCount"] == 4
    assert description["LocalSecondaryIndexes"][0]["ItemCount"] == 4


def test_index_membership_changes_and_invalid_keys_roll_back(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    indexed_table(ddb)
    key = {"pk": {"S": "p"}, "sk": {"N": "1"}}
    ddb.put_item(TableName="records", Item={**key, "bucket": {"S": "group"}, "rank": {"N": "1"}})
    ddb.update_item(TableName="records", Key=key, UpdateExpression="SET #bucket=:new", ExpressionAttributeNames={"#bucket": "bucket"}, ExpressionAttributeValues={":new": {"S": "other"}})
    assert query(ddb)["Count"] == 0 and query(ddb, "other")["Count"] == 1
    before = ddb.get_item(TableName="records", Key=key)["Item"]
    with pytest.raises(ClientError) as error:
        ddb.update_item(TableName="records", Key=key, AttributeUpdates={"rank": {"Action": "PUT", "Value": {"S": "bad"}}})
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == before
    with pytest.raises(ClientError):
        ddb.batch_write_item(RequestItems={"records": [
            {"PutRequest": {"Item": {"pk": {"S": "new"}, "sk": {"N": "1"}}}},
            {"PutRequest": {"Item": {**key, "bucket": {"N": "2"}}}},
        ]})
    assert "Item" not in ddb.get_item(TableName="records", Key={"pk": {"S": "new"}, "sk": {"N": "1"}})
    ddb.update_item(TableName="records", Key=key, AttributeUpdates={"rank": {"Action": "DELETE"}})
    assert query(ddb, "other")["Count"] == 0
    ddb.update_item(TableName="records", Key=key, AttributeUpdates={"rank": {"Value": {"N": "2"}}})
    assert query(ddb, "other")["Count"] == 1
    ddb.delete_item(TableName="records", Key=key)
    assert query(ddb, "other")["Count"] == 0


def test_gsi_creation_backfills_updates_capacity_and_deletion_prunes_definitions(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for name, group in [("valid", {"S": "group"}), ("violation", {"N": "1"})]:
        ddb.put_item(TableName="records", Item={"pk": {"S": name}, "bucket": group, "rank": {"N": "1"}})
    index = {"IndexName": "by-group", "KeySchema": [{"AttributeName": "bucket", "KeyType": "HASH"}, {"AttributeName": "rank", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}
    description = ddb.update_table(TableName="records", AttributeDefinitions=[{"AttributeName": "bucket", "AttributeType": "S"}, {"AttributeName": "rank", "AttributeType": "N"}], GlobalSecondaryIndexUpdates=[{"Create": index}])["TableDescription"]
    assert description["GlobalSecondaryIndexes"][0]["IndexStatus"] == "ACTIVE"
    assert query(ddb)["Items"] == [{"pk": {"S": "valid"}, "bucket": {"S": "group"}, "rank": {"N": "1"}}]
    description = ddb.update_table(TableName="records", BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}, GlobalSecondaryIndexUpdates=[{"Update": {"IndexName": "by-group", "ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 8}}}])["TableDescription"]
    assert description["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]["WriteCapacityUnits"] == 8
    with pytest.raises(ClientError):
        ddb.update_table(TableName="records", AttributeDefinitions=[{"AttributeName": "bucket", "AttributeType": "N"}], GlobalSecondaryIndexUpdates=[{"Create": {**index, "IndexName": "conflict"}}])
    assert len(ddb.describe_table(TableName="records")["Table"]["GlobalSecondaryIndexes"]) == 1
    description = ddb.update_table(TableName="records", GlobalSecondaryIndexUpdates=[{"Delete": {"IndexName": "by-group"}}])["TableDescription"]
    assert not description.get("GlobalSecondaryIndexes")
    assert description["AttributeDefinitions"] == [{"AttributeName": "pk", "AttributeType": "S"}]
    assert ddb.scan(TableName="records")["Count"] == 2


def test_index_scans_filter_after_evaluation_and_skip_sparse_items(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    indexed_table(ddb)
    for index in range(3):
        ddb.put_item(TableName="records", Item={"pk": {"S": "p"}, "sk": {"N": str(index)}, "bucket": {"S": "group"}, "rank": {"N": "1"}, "payload": {"S": "keep" if index == 2 else "drop"}, "hidden": {"S": "secret"}})
    ddb.put_item(TableName="records", Item={"pk": {"S": "sparse"}, "sk": {"N": "9"}})
    args = dict(TableName="records", IndexName="by-group", FilterExpression="payload=:keep", ExpressionAttributeValues={":keep": {"S": "keep"}})
    first = ddb.scan(**args, Limit=2)
    assert first["Items"] == [] and first["Count"] == 0 and first["ScannedCount"] == 2
    assert set(first["LastEvaluatedKey"]) == {"pk", "sk", "bucket", "rank"}
    next_page = ddb.scan(**args, ExclusiveStartKey=first["LastEvaluatedKey"])
    assert next_page["Count"] == next_page["ScannedCount"] == 1
    assert next_page["Items"][0]["sk"]["N"] == "2"
    assert "hidden" not in next_page["Items"][0]
    with pytest.raises(ClientError):
        ddb.scan(TableName="records", IndexName="by-group", ConsistentRead=True)
    with pytest.raises(ClientError):
        ddb.scan(TableName="records", IndexName="by-group", ProjectionExpression="hidden")


def test_hash_only_index_pagination_survives_cursor_deletion(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    ddb.create_table(TableName="records", BillingMode="PAY_PER_REQUEST", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}], AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "bucket", "AttributeType": "S"}], GlobalSecondaryIndexes=[{"IndexName": "by-group", "KeySchema": [{"AttributeName": "bucket", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}])
    for name in ["a", "b", "c"]:
        ddb.put_item(TableName="records", Item={"pk": {"S": name}, "bucket": {"S": "group"}})
    first = query(ddb, Limit=1)
    assert first["Count"] == 1
    ddb.delete_item(TableName="records", Key={"pk": first["LastEvaluatedKey"]["pk"]})
    rest = query(ddb, ExclusiveStartKey=first["LastEvaluatedKey"])
    assert rest["Count"] == 2
    assert {item["pk"]["S"] for item in first["Items"] + rest["Items"]} == {"a", "b", "c"}


def test_on_demand_capacity_updates_are_rejected_atomically(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    with pytest.raises(ClientError) as error:
        table(ddb, ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5})
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert not ddb.list_tables()["TableNames"]
    indexed_table(ddb)
    for options in [
        {"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}},
        {"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "by-group", "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}}]},
    ]:
        with pytest.raises(ClientError) as error:
            ddb.update_table(TableName="records", **options)
        assert error.value.response["Error"]["Code"] == "ValidationException"
    description = ddb.describe_table(TableName="records")["Table"]
    assert description["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST"
    assert description["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]["ReadCapacityUnits"] == 0
