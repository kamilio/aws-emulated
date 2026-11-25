import concurrent.futures

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


def test_numeric_query_order_bounds_filter_pages_and_deleted_cursor(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb, sort=True)
    numbers = ["-10", "-2", "0", "1.5", "2", "10", "9007199254740992", "9007199254740993"]
    for partition in ["selected", "other"]:
        for number in numbers:
            ddb.put_item(TableName="records", Item={"pk": {"S": partition}, "sk": {"N": number}, "enabled": {"BOOL": number == "2"}})
    query = dict(TableName="records", KeyConditionExpression="pk=:pk", ExpressionAttributeValues={":pk": {"S": "selected"}})
    result = ddb.query(**query)
    assert [item["sk"]["N"] for item in result["Items"]] == numbers
    assert result["Count"] == result["ScannedCount"] == 8
    pages = list(ddb.get_paginator("query").paginate(**query, ScanIndexForward=False, PaginationConfig={"PageSize": 3}))
    assert [item["sk"]["N"] for page in pages for item in page["Items"]] == list(reversed(numbers))
    bounds = {":pk": {"S": "selected"}, ":low": {"N": "1.5"}, ":high": {"N": "10"}}
    result = ddb.query(TableName="records", KeyConditionExpression="pk=:pk AND sk BETWEEN :low AND :high", ExpressionAttributeValues=bounds)
    assert [item["sk"]["N"] for item in result["Items"]] == ["1.5", "2", "10"]
    filtered = {**query, "FilterExpression": "enabled=:yes", "ExpressionAttributeValues": {**query["ExpressionAttributeValues"], ":yes": {"BOOL": True}}}
    first = ddb.query(**filtered, Limit=2)
    assert first["Count"] == 0 and first["ScannedCount"] == 2 and first["Items"] == []
    assert "LastEvaluatedKey" in first
    assert [item["sk"]["N"] for page in ddb.get_paginator("query").paginate(**filtered, PaginationConfig={"PageSize": 2}) for item in page["Items"]] == ["2"]
    first = ddb.query(**query, Limit=2)
    ddb.delete_item(TableName="records", Key=first["LastEvaluatedKey"])
    assert [item["sk"]["N"] for item in ddb.query(**query, ExclusiveStartKey=first["LastEvaluatedKey"])["Items"]] == numbers[2:]


@pytest.mark.parametrize("kind,values,prefix", [("S", ["a", "aa", "b", "é", "日本"], "a"), ("B", [b"\0", b"\0\xff", b"\x01", b"\x80", b"\xff"], b"\0")])
def test_string_binary_query_sorting_and_legacy_key_conditions(emulator, kind, values, prefix):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    ddb.create_table(TableName="records", BillingMode="PAY_PER_REQUEST", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}], AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "N"}, {"AttributeName": "sk", "AttributeType": kind}])
    for value in reversed(values):
        ddb.put_item(TableName="records", Item={"pk": {"N": "1.00"}, "sk": {kind: value}})
    result = ddb.query(TableName="records", KeyConditionExpression="pk=:pk", ExpressionAttributeValues={":pk": {"N": "1e0"}})
    assert [item["sk"][kind] for item in result["Items"]] == values
    legacy = ddb.query(TableName="records", KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "1"}]}, "sk": {"ComparisonOperator": "BEGINS_WITH", "AttributeValueList": [{kind: prefix}]}})
    assert [item["sk"][kind] for item in legacy["Items"]] == values[:2]


def test_nested_conditions_functions_and_scan_limit_before_filter(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for index in range(4):
        ddb.put_item(TableName="records", Item={"pk": {"S": str(index)}, "doc": {"M": {"items": {"L": [{"N": str(index)}, {"S": "hello"}]}}}, "labels": {"SS": ["one", "two"]}, "empty": {"NULL": True}, "word": {"S": "éclair"}})
    expression = "(doc.#items[0] BETWEEN :low AND :high AND contains(labels,:label)) AND NOT attribute_not_exists(#empty) AND attribute_type(doc,:map) AND begins_with(word,:prefix) AND size(word)=:bytes"
    args = dict(TableName="records", FilterExpression=expression, ExpressionAttributeNames={"#items": "items", "#empty": "empty"}, ExpressionAttributeValues={":low": {"N": "2"}, ":high": {"N": "3"}, ":label": {"S": "one"}, ":map": {"S": "M"}, ":prefix": {"S": "é"}, ":bytes": {"N": "7"}}, ProjectionExpression="pk")
    first = ddb.scan(**args, Limit=2)
    assert first["Items"] == [] and first["Count"] == 0 and first["ScannedCount"] == 2
    assert {item["pk"]["S"] for page in ddb.get_paginator("scan").paginate(**args, PaginationConfig={"PageSize": 2}) for item in page["Items"]} == {"2", "3"}
    selected = ddb.scan(TableName="records", FilterExpression="doc.#items[0] IN (:one,:three) OR attribute_not_exists(doc.#items[1])", ExpressionAttributeNames={"#items": "items"}, ExpressionAttributeValues={":one": {"N": "1"}, ":three": {"N": "3"}})
    assert {item["pk"]["S"] for item in selected["Items"]} == {"1", "3"}


def test_conditional_version_updates_are_atomic(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "versioned"}}
    ddb.put_item(TableName="records", Item={**key, "version": {"N": "9007199254740993"}, "winner": {"S": "none"}})

    def change(index):
        try:
            ddb.update_item(TableName="records", Key=key, UpdateExpression="SET #version=:next, winner=:winner", ConditionExpression="#version=:old", ExpressionAttributeNames={"#version": "version"}, ExpressionAttributeValues={":old": {"N": "9007199254740993"}, ":next": {"N": "9007199254740994"}, ":winner": {"S": str(index)}})
            return str(index)
        except ClientError as error:
            assert error.response["Error"]["Code"] == "ConditionalCheckFailedException"
            return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        winners = [value for value in pool.map(change, range(20)) if value is not None]
    assert len(winners) == 1
    assert ddb.get_item(TableName="records", Key=key)["Item"]["winner"]["S"] == winners[0]


@pytest.mark.parametrize("expression,values", [
    ("sk=:one", {":one": {"N": "1"}}),
    ("pk>:pk", {":pk": {"S": "p"}}),
    ("pk=:pk OR sk=:one", {":pk": {"S": "p"}, ":one": {"N": "1"}}),
    ("pk=:pk AND begins_with(sk,:one)", {":pk": {"S": "p"}, ":one": {"N": "1"}}),
    ("pk=:pk AND sk BETWEEN :high AND :low", {":pk": {"S": "p"}, ":high": {"N": "2"}, ":low": {"N": "1"}}),
    ("pk=:pk AND extra=:one", {":pk": {"S": "p"}, ":one": {"N": "1"}}),
])
def test_query_rejects_invalid_key_conditions_on_empty_tables(emulator, expression, values):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb, sort=True)
    with pytest.raises(ClientError) as error:
        ddb.query(TableName="records", KeyConditionExpression=expression, ExpressionAttributeValues=values)
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_malformed_conditions_do_not_write_and_deep_nesting_does_not_crash(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for expression in ["attribute_exists(pk", "pk = :missing", "size(pk)", "attribute_type(pk,:bad)", "size = :bad", "(" * 200 + "attribute_not_exists(pk)" + ")" * 200]:
        with pytest.raises(ClientError) as error:
            ddb.put_item(TableName="records", Item={"pk": {"S": "invalid"}}, ConditionExpression=expression, ExpressionAttributeValues={":bad": {"N": "1"}})
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert "Item" not in ddb.get_item(TableName="records", Key={"pk": {"S": "invalid"}})


def test_function_names_can_be_literal_attributes_and_contains_rejects_same_path(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    ddb.put_item(TableName="records", Item={"pk": {"S": "key"}, "contains": {"S": "literal"}})
    assert ddb.scan(TableName="records", FilterExpression="contains=:value", ExpressionAttributeValues={":value": {"S": "literal"}})["Count"] == 1
    with pytest.raises(ClientError) as error:
        ddb.scan(TableName="records", FilterExpression="contains(pk, pk)")
    assert error.value.response["Error"]["Code"] == "ValidationException"
