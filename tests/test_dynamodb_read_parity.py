"""Native SDK regressions against DynamoDB's Query and batch/transaction read contracts."""

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


@pytest.fixture
def ddb(emulator):
    _, endpoint, _ = emulator()
    return client(endpoint)


def key(number, partition="p"):
    return {"pk": {"S": partition}, "sk": {"N": str(number)}}


def test_query_limit_terminal_page_count_and_reverse_order(ddb):
    # API_Query: Limit counts evaluated items, before filtering/projection.
    table(ddb, sort=True)
    for number in [10, -2, 1]:
        ddb.put_item(TableName="records", Item={**key(number), "keep": {"BOOL": False}})
    args = dict(TableName="records", KeyConditionExpression="pk=:p",
                ExpressionAttributeValues={":p": {"S": "p"}})
    result = ddb.query(**args, Limit=3, ScanIndexForward=False, ProjectionExpression="sk")
    assert result["Items"] == [{"sk": {"N": str(n)}} for n in [10, 1, -2]]
    assert result["LastEvaluatedKey"] == key(-2)
    terminal = ddb.query(**args, ExclusiveStartKey=result["LastEvaluatedKey"], ScanIndexForward=False)
    assert terminal["Items"] == [] and "LastEvaluatedKey" not in terminal
    filtered = ddb.query(**{**args, "ExpressionAttributeValues": {":p": {"S": "p"}, ":yes": {"BOOL": True}}},
                         FilterExpression="keep=:yes", Select="COUNT", Limit=3)
    assert filtered["Count"] == 0 and filtered["ScannedCount"] == 3
    assert "Items" not in filtered
    assert filtered["LastEvaluatedKey"] == key(10)


def test_query_megabyte_limit_precedes_projection_and_filter(ddb):
    table(ddb, sort=True)
    for number in range(4):
        ddb.put_item(TableName="records", Item={**key(number), "payload": {"S": "x" * 350000}})
    args = dict(TableName="records", KeyConditionExpression="pk=:p",
                ExpressionAttributeValues={":p": {"S": "p"}}, ProjectionExpression="sk")
    first = ddb.query(**args)
    assert first["ScannedCount"] == 2
    assert first["LastEvaluatedKey"] == key(1)
    second = ddb.query(**args, ExclusiveStartKey=first["LastEvaluatedKey"])
    assert second["Items"] == [{"sk": {"N": "2"}}, {"sk": {"N": "3"}}]
    assert "LastEvaluatedKey" not in second


@pytest.mark.parametrize("operation", ["query", "batch", "transaction"])
def test_read_projection_bindings_rejected_on_missing_items(ddb, operation):
    table(ddb, sort=True)
    projection = dict(ProjectionExpression="pk", ExpressionAttributeNames={"#unused": "other"})
    with pytest.raises(ClientError) as error:
        if operation == "query":
            ddb.query(TableName="records", KeyConditionExpression="pk=:p",
                      ExpressionAttributeValues={":p": {"S": "p"}}, **projection)
        elif operation == "batch":
            ddb.batch_get_item(RequestItems={"records": {"Keys": [key(0)], **projection}})
        else:
            ddb.transact_get_items(TransactItems=[{"Get": {"TableName": "records", "Key": key(0), **projection}}])
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_batch_partition_pagination_preserves_projection_and_consistency(ddb):
    # API_BatchGetItem: partial results above 1MB per partition, retryable envelope.
    table(ddb, sort=True)
    for number in range(4):
        ddb.put_item(TableName="records", Item={**key(number), "payload": {"S": "x" * 350000}})
    request = {"Keys": [key(n) for n in range(5)], "ConsistentRead": True,
               "ProjectionExpression": "#pk, sk", "ExpressionAttributeNames": {"#pk": "pk"}}
    first = ddb.batch_get_item(RequestItems={"records": request}, ReturnConsumedCapacity="INDEXES")
    assert {item["sk"]["N"] for item in first["Responses"]["records"]} == {"0", "1"}
    pending = first["UnprocessedKeys"]["records"]
    assert pending == {**request, "Keys": [key(2), key(3)]}
    assert first["ConsumedCapacity"][0]["CapacityUnits"] == 173
    assert first["ConsumedCapacity"][0]["Table"]["ReadCapacityUnits"] == 173
    second = ddb.batch_get_item(RequestItems=first["UnprocessedKeys"])
    assert {item["sk"]["N"] for item in second["Responses"]["records"]} == {"2", "3"}
    assert second["UnprocessedKeys"] == {}
    assert "ConsumedCapacity" not in second


def test_batch_sixteen_megabyte_limit_and_duplicate_numeric_keys(ddb):
    table(ddb, sort=True)
    keys = [key(0, f"p{n:02}") for n in range(49)]
    for item_key in keys:
        ddb.put_item(TableName="records", Item={**item_key, "payload": {"S": "x" * 350000}})
    first = ddb.batch_get_item(RequestItems={"records": {"Keys": keys}})
    assert len(first["Responses"]["records"]) == 47
    assert len(first["UnprocessedKeys"]["records"]["Keys"]) == 2
    second = ddb.batch_get_item(RequestItems=first["UnprocessedKeys"])
    assert len(second["Responses"]["records"]) == 2
    assert second["UnprocessedKeys"] == {}
    with pytest.raises(ClientError) as error:
        ddb.batch_get_item(RequestItems={"records": {"Keys": [key(1), key("1.00")]}})
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_transaction_order_missing_items_nested_projection_and_capacity(ddb):
    table(ddb, sort=True)
    for number in [1, 2]:
        ddb.put_item(TableName="records", Item={**key(number), "doc": {"M": {"values": {"L": [{"N": str(number)}, {"S": "ignored"}]}}}})
    reads = [
        {"Get": {"TableName": "records", "Key": key(2), "ProjectionExpression": "doc.#v[0]", "ExpressionAttributeNames": {"#v": "values"}}},
        {"Get": {"TableName": "records", "Key": key(9)}},
        {"Get": {"TableName": "records", "Key": key(1), "ProjectionExpression": "sk"}},
    ]
    result = ddb.transact_get_items(TransactItems=reads, ReturnConsumedCapacity="TOTAL")
    assert result["Responses"] == [
        {"Item": {"doc": {"M": {"values": {"L": [{"N": "2"}]}}}}}, {}, {"Item": {"sk": {"N": "1"}}}
    ]
    assert result["ConsumedCapacity"][0]["CapacityUnits"] == 6


def test_transaction_four_megabyte_limit_before_projection(ddb):
    table(ddb, sort=True)
    for number in range(12):
        ddb.put_item(TableName="records", Item={**key(number), "payload": {"S": "x" * 350000}})
    reads = [{"Get": {"TableName": "records", "Key": key(n), "ProjectionExpression": "sk"}} for n in range(12)]
    assert len(ddb.transact_get_items(TransactItems=reads[:11])["Responses"]) == 11
    with pytest.raises(ClientError) as error:
        ddb.transact_get_items(TransactItems=reads)
    assert error.value.response["Error"]["Code"] == "ValidationException"
