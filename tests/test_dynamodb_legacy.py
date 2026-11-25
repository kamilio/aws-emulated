import concurrent.futures

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table
from test_dynamodb_indexes import indexed_table


@pytest.mark.parametrize("operation", ["put_item", "update_item", "delete_item"])
def test_expected_conditions_compare_original_items_and_roll_back(emulator, operation):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "revision": {"N": "9007199254740993"}, "state": {"S": "ready"}, "nullable": {"NULL": True}, "labels": {"SS": ["a", "b"]}}
    ddb.put_item(TableName="records", Item=original)
    arguments = {"Item": {**key, "updated": {"BOOL": True}}} if operation == "put_item" else {"Key": key}
    if operation == "update_item":
        arguments["AttributeUpdates"] = {"updated": {"Value": {"BOOL": True}}}
    for expected in [
        {"revision": {"Value": {"N": "9007199254740992"}}},
        {"nullable": {"Exists": False}},
        {"state": {"ComparisonOperator": "NE", "AttributeValueList": [{"S": "ready"}]}},
    ]:
        with pytest.raises(ClientError) as error:
            getattr(ddb, operation)(TableName="records", Expected=expected, **arguments)
        assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    result = getattr(ddb, operation)(TableName="records", Expected={
        "revision": {"Exists": True, "Value": {"N": "9007199254740993.0"}},
        "state": {"ComparisonOperator": "EQ", "Value": {"S": "ready"}},
        "nullable": {"ComparisonOperator": "NOT_NULL"},
        "labels": {"ComparisonOperator": "EQ", "AttributeValueList": [{"SS": ["b", "a"]}]},
        "absent": {"Exists": False},
    }, ReturnValues="ALL_OLD", **arguments)
    assert result["Attributes"] == original
    current = ddb.get_item(TableName="records", Key=key)
    if operation == "delete_item":
        assert "Item" not in current
    else:
        assert current["Item"]["updated"] == {"BOOL": True}


def test_legacy_expected_lock_acquisition_is_atomic(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)

    def acquire(index):
        try:
            ddb.put_item(TableName="records", Item={"pk": {"S": "lock"}, "owner": {"N": str(index)}}, Expected={"pk": {"Exists": False}})
            return index
        except ClientError as error:
            assert error.response["Error"]["Code"] == "ConditionalCheckFailedException"
            return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        winners = [result for result in pool.map(acquire, range(24)) if result is not None]
    assert len(winners) == 1
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "lock"}})["Item"]["owner"]["N"] == str(winners[0])


@pytest.mark.parametrize("operator, operands, expected", [
    ("EQ", [{"S": "alpha"}], {"a"}),
    ("NE", [{"S": "alpha"}], {"b", "c", "d"}),
    ("LT", [{"S": "alpha"}], {"b"}),
    ("LE", [{"S": "alpha"}], {"a", "b"}),
    ("GT", [{"S": "alpha"}], {"c"}),
    ("GE", [{"S": "alpha"}], {"a", "c"}),
    ("NULL", [], {"d"}),
    ("NOT_NULL", [], {"a", "b", "c"}),
    ("CONTAINS", [{"S": "al"}], {"a", "b"}),
    ("NOT_CONTAINS", [{"S": "al"}], {"c"}),
    ("BEGINS_WITH", [{"S": "al"}], {"a", "b"}),
    ("IN", [{"S": "alpha"}, {"S": "beta"}], {"a", "c"}),
    ("BETWEEN", [{"S": "al"}, {"S": "alpha"}], {"a", "b"}),
])
def test_legacy_scan_filters_apply_before_projection_and_after_page_limits(emulator, operator, operands, expected):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for key, value in [("a", "alpha"), ("b", "al"), ("c", "beta"), ("d", None)]:
        item = {"pk": {"S": key}, "hidden": {"S": "omit"}}
        if value is not None:
            item["value"] = {"S": value}
        ddb.put_item(TableName="records", Item=item)
    pages = list(ddb.get_paginator("scan").paginate(TableName="records", ScanFilter={"value": {"ComparisonOperator": operator, "AttributeValueList": operands}}, AttributesToGet=["pk"], PaginationConfig={"PageSize": 1}))
    assert sum(page["ScannedCount"] for page in pages) == 4
    assert sum(page["Count"] for page in pages) == len(expected)
    assert {item["pk"]["S"] for page in pages for item in page["Items"]} == expected
    assert all(set(item) == {"pk"} for page in pages for item in page["Items"])


def test_legacy_binary_contains_and_literal_attribute_selection(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    item = {**key, "binary": {"B": b"a\x00\xffz"}, "literal.with.dots": {"S": "literal"}, "list[0]": {"BOOL": True}, "list": {"L": [{"S": "nested"}]}}
    ddb.put_item(TableName="records", Item=item)
    for operator, operand, count in [("CONTAINS", b"\x00\xff", 1), ("CONTAINS", b"", 1), ("NOT_CONTAINS", b"\x00\xff", 0), ("BEGINS_WITH", b"a\x00", 1)]:
        assert ddb.scan(TableName="records", ScanFilter={"binary": {"ComparisonOperator": operator, "AttributeValueList": [{"B": operand}]}}, Select="COUNT")["Count"] == count
    projection = ["literal.with.dots", "list[0]"]
    expected = {name: item[name] for name in projection}
    assert ddb.get_item(TableName="records", Key=key, AttributesToGet=projection)["Item"] == expected
    assert ddb.batch_get_item(RequestItems={"records": {"Keys": [key], "AttributesToGet": projection}})["Responses"]["records"] == [expected]


def test_legacy_query_filters_or_conditions_and_index_restrictions(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    indexed_table(ddb)
    for number in range(3):
        ddb.put_item(TableName="records", Item={"pk": {"S": "group"}, "sk": {"N": str(number)}, "bucket": {"S": "group"}, "rank": {"N": str(number)}, "payload": {"S": str(number)}, "hidden": {"S": "private"}})
    key_conditions = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "group"}]}}
    filters = {"payload": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "1"}]}, "hidden": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "different"}]}}
    result = ddb.query(TableName="records", KeyConditions=key_conditions, QueryFilter=filters, ConditionalOperator="OR", AttributesToGet=["sk"])
    assert result["Items"] == [{"sk": {"N": "1"}}] and result["ScannedCount"] == 3
    assert ddb.query(TableName="records", KeyConditions=key_conditions, QueryFilter=filters, ConditionalOperator="AND")["Count"] == 0
    for operation, arguments, filter_name in [
        (ddb.query, {"KeyConditions": {"bucket": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "group"}]}}}, "QueryFilter"),
        (ddb.scan, {}, "ScanFilter"),
    ]:
        assert operation(TableName="records", IndexName="by-group", **arguments, **{filter_name: {"payload": filters["payload"]}}, AttributesToGet=["payload"])["Items"] == [{"payload": {"S": "1"}}]
        with pytest.raises(ClientError):
            operation(TableName="records", IndexName="by-group", **arguments, **{filter_name: {"hidden": filters["hidden"]}})
    with pytest.raises(ClientError):
        ddb.query(TableName="records", KeyConditions=key_conditions, QueryFilter={"pk": {"ComparisonOperator": "NOT_NULL"}})
    # KeyConditions remains valid alongside a modern projection or filter.
    assert ddb.query(TableName="records", KeyConditions=key_conditions, ProjectionExpression="sk")["Count"] == 3
    key = {"pk": {"S": "group"}, "sk": {"N": "1"}}
    ddb.update_item(TableName="records", Key=key, AttributeUpdates={"hidden": {"Value": {"S": "updated"}}}, Expected={"payload": {"Value": {"S": "no match"}}, "hidden": {"Value": {"S": "private"}}}, ConditionalOperator="OR")
    assert ddb.get_item(TableName="records", Key=key)["Item"]["hidden"] == {"S": "updated"}


def test_legacy_operand_validation_and_mixed_generation_requests_do_not_write(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "state": {"S": "ready"}}
    ddb.put_item(TableName="records", Item=original)
    bad_conditions = [
        {"Exists": True}, {"Exists": False, "Value": {"S": "ready"}},
        {"ComparisonOperator": "BETWEEN", "AttributeValueList": [{"N": "2"}, {"N": "1"}]},
        {"ComparisonOperator": "BETWEEN", "AttributeValueList": [{"S": "1"}, {"N": "2"}]},
        {"ComparisonOperator": "BEGINS_WITH", "Value": {"N": "1"}},
        {"ComparisonOperator": "CONTAINS", "Value": {"SS": ["ready"]}},
        {"ComparisonOperator": "EQ", "Value": {"S": "ready"}, "AttributeValueList": []},
        {"ComparisonOperator": "EQ", "AttributeValueList": []},
        {"ComparisonOperator": "IN", "AttributeValueList": []},
        {"ComparisonOperator": "INVALID", "Value": {"S": "ready"}},
    ]
    for condition in bad_conditions:
        with pytest.raises(ClientError) as error:
            ddb.delete_item(TableName="records", Key=key, Expected={"state": condition})
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    for fields in [
        {"Expected": {"pk": {"Exists": False}}, "UpdateExpression": "REMOVE state"},
        {"AttributeUpdates": {"state": {"Action": "DELETE"}}, "ConditionExpression": "attribute_exists(pk)"},
        {"AttributeUpdates": {"state": {"Action": "DELETE"}}, "Expected": {"pk": {"ComparisonOperator": "NOT_NULL"}}, "ConditionalOperator": "OR"},
        {"AttributeUpdates": {"state": {"Action": "DELETE"}}, "ConditionalOperator": "AND"},
    ]:
        with pytest.raises(ClientError) as error:
            ddb.update_item(TableName="records", Key=key, **fields)
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    for fields in [
        {"AttributesToGet": ["pk"], "FilterExpression": "attribute_exists(pk)"},
        {"ScanFilter": {"state": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "ready"}]}}, "ProjectionExpression": "pk"},
        {"ConditionalOperator": "OR"},
        {"ConditionalOperator": "XOR", "ScanFilter": {}},
        {"AttributesToGet": ["pk", "pk"]},
    ]:
        with pytest.raises(ClientError) as error:
            ddb.scan(TableName="records", **fields)
        assert error.value.response["Error"]["Code"] == "ValidationException"


def test_legacy_in_accepts_more_than_expression_limit_and_validates_all_branches(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "state": {"S": "last"}}
    ddb.put_item(TableName="records", Item=original)
    operands = [{"S": str(index)} for index in range(150)] + [{"S": "last"}]
    assert ddb.scan(TableName="records", ScanFilter={"state": {"ComparisonOperator": "IN", "AttributeValueList": operands}})["Items"] == [original]
    ddb.put_item(TableName="records", Item=original, Expected={"state": {"ComparisonOperator": "IN", "AttributeValueList": operands}})
    with pytest.raises(ClientError) as error:
        ddb.delete_item(TableName="records", Key=key, Expected={"pk": {"ComparisonOperator": "NOT_NULL"}, "state": {"ComparisonOperator": "EQ", "Value": {"N": "NaN"}}}, ConditionalOperator="OR")
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == original


def test_batch_rejects_mixed_projection_generations_across_tables(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    for name in ["first", "second"]:
        table(ddb, name)
        ddb.put_item(TableName=name, Item={"pk": {"S": "key"}, "value": {"S": name}})
    key = {"pk": {"S": "key"}}
    with pytest.raises(ClientError) as error:
        ddb.batch_get_item(RequestItems={"first": {"Keys": [key], "AttributesToGet": ["pk"]}, "second": {"Keys": [key], "ProjectionExpression": "pk"}})
    assert error.value.response["Error"]["Code"] == "ValidationException"
    result = ddb.batch_get_item(RequestItems={name: {"Keys": [key], "AttributesToGet": ["value"]} for name in ["first", "second"]})
    assert result["Responses"] == {name: [{"value": {"S": name}}] for name in ["first", "second"]}


def test_large_legacy_condition_map_remains_atomic_and_does_not_crash(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    expected = {f"absent{index}": {"Exists": False} for index in range(2000)}
    ddb.put_item(TableName="records", Item=key, Expected=expected)
    expected["pk"] = {"Exists": False}
    with pytest.raises(ClientError) as error:
        ddb.delete_item(TableName="records", Key=key, Expected=expected)
    assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == key
