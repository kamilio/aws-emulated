import concurrent.futures
import copy
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table
from test_dynamodb_indexes import indexed_table


def put(name, item, **options):
    return {"Put": {"TableName": name, "Item": item, **options}}


def get(name, key, **options):
    return {"Get": {"TableName": name, "Key": key, **options}}


def test_transaction_mixes_tables_and_actions_and_survives_restart(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    for name in ["first", "second"]:
        table(ddb, name)
    key = {"pk": {"S": "key"}}
    ddb.put_item(TableName="first", Item={**key, "n": {"N": "5"}, "document": {"M": {"score": {"N": "1"}}}})
    ddb.put_item(TableName="second", Item={**key, "gone": {"BOOL": True}})
    actions = [
        {"ConditionCheck": {"TableName": "first", "Key": {"pk": {"S": "guard"}}, "ConditionExpression": "attribute_not_exists(pk)"}},
        {"Update": {"TableName": "first", "Key": key, "UpdateExpression": "SET n=n+:one, #doc.score=:score", "ExpressionAttributeNames": {"#doc": "document"}, "ExpressionAttributeValues": {":one": {"N": "1"}, ":score": {"N": "2"}}}},
        {"Delete": {"TableName": "second", "Key": key}},
        put("second", {"pk": {"S": "created"}, "data": {"B": b"\x00\xff"}}),
    ]
    response = ddb.transact_write_items(TransactItems=actions, ClientRequestToken="mixed-transaction", ReturnConsumedCapacity="TOTAL")
    charges = {entry["TableName"]: entry for entry in response["ConsumedCapacity"]}
    assert charges["first"]["ReadCapacityUnits"] == 2
    assert charges["first"]["WriteCapacityUnits"] == 2
    assert charges["second"]["WriteCapacityUnits"] == 4
    process.kill()
    process.wait(timeout=10)
    emulator()
    response = ddb.transact_get_items(TransactItems=[get("second", key), get("first", key, ProjectionExpression="n,#doc.score", ExpressionAttributeNames={"#doc": "document"}), get("second", {"pk": {"S": "created"}})], ReturnConsumedCapacity="INDEXES")
    assert response["Responses"] == [{}, {"Item": {"n": {"N": "6"}, "document": {"M": {"score": {"N": "2"}}}}}, {"Item": {"pk": {"S": "created"}, "data": {"B": b"\x00\xff"}}}]
    assert [entry["TableName"] for entry in response["ConsumedCapacity"]] == ["second", "first"]
    assert response["ConsumedCapacity"][0]["Table"]["ReadCapacityUnits"] == 4
    replay = ddb.transact_write_items(TransactItems=actions, ClientRequestToken="mixed-transaction", ReturnConsumedCapacity="TOTAL")
    assert all(entry["WriteCapacityUnits"] == 0 for entry in replay["ConsumedCapacity"])
    assert ddb.get_item(TableName="first", Key=key)["Item"]["n"] == {"N": "6"}


@pytest.mark.parametrize("failing", [0, 1, 2])
def test_cancellation_reasons_preserve_order_and_roll_back_every_write(emulator, failing):
    _, endpoint, database = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "existing"}}
    original = {**key, "data": {"B": b"before"}}
    ddb.put_item(TableName="records", Item=original)
    actions = [put("records", {"pk": {"S": "one"}}), put("records", {"pk": {"S": "two"}})]
    actions.insert(failing, put("records", {**key, "data": {"B": b"after"}}, ConditionExpression="attribute_not_exists(pk)", ReturnValuesOnConditionCheckFailure="ALL_OLD"))
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=actions, ClientRequestToken="retry-after-failure")
    assert error.value.response["Error"]["Code"] == "TransactionCanceledException"
    reasons = error.value.response["CancellationReasons"]
    assert [reason["Code"] for reason in reasons] == ["ConditionalCheckFailed" if index == failing else "None" for index in range(3)]
    assert reasons[failing]["Item"] == original
    assert ddb.scan(TableName="records")["Items"] == [original]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM dynamodb_transactions").fetchone()[0] == 0
    # Cancellation does not consume the token; the same request can later succeed.
    ddb.delete_item(TableName="records", Key=key)
    ddb.transact_write_items(TransactItems=actions, ClientRequestToken="retry-after-failure")
    assert ddb.scan(TableName="records")["Count"] == 3


def test_multiple_failure_reasons_and_invalid_keys_do_not_leave_partial_changes(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "present"}}
    ddb.put_item(TableName="records", Item=key)
    actions = [
        put("records", {"pk": {"S": "created"}}),
        {"ConditionCheck": {"TableName": "records", "Key": key, "ConditionExpression": "attribute_not_exists(pk)"}},
        {"Delete": {"TableName": "records", "Key": {"wrong": {"S": "key"}}}},
        {"Update": {"TableName": "records", "Key": {"pk": {"S": "missing"}}, "UpdateExpression": "SET destField=absentField", "ConditionExpression": "attribute_exists(pk)", "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}},
    ]
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=actions)
    assert [reason["Code"] for reason in error.value.response["CancellationReasons"]] == ["None", "ConditionalCheckFailed", "ValidationError", "ConditionalCheckFailed"]
    assert all("Item" not in reason for reason in error.value.response["CancellationReasons"])
    assert ddb.scan(TableName="records")["Items"] == [key]


def test_transaction_token_canonical_values_mismatch_expiration_and_scopes(emulator):
    process, endpoint, database = emulator()
    ddb = client(endpoint)
    arn = table(ddb)["TableArn"]
    key = {"pk": {"S": "key"}}
    action = {"Update": {"TableName": "records", "Key": key, "UpdateExpression": "ADD n :one", "ExpressionAttributeValues": {":one": {"N": "1"}}}}
    ddb.transact_write_items(TransactItems=[action], ClientRequestToken="counter-token")
    equivalent = copy.deepcopy(action)
    equivalent["Update"]["TableName"] = arn
    equivalent["Update"]["ExpressionAttributeValues"][":one"] = {"N": "1.00"}
    ddb.transact_write_items(TransactItems=[equivalent], ClientRequestToken="counter-token", ReturnConsumedCapacity="NONE", ReturnItemCollectionMetrics="NONE")
    process.kill()
    process.wait(timeout=10)
    emulator()
    ddb.transact_write_items(TransactItems=[action], ClientRequestToken="counter-token")
    for options in [{"ReturnConsumedCapacity": "TOTAL"}, {"ReturnItemCollectionMetrics": "SIZE"}]:
        with pytest.raises(ClientError) as error:
            ddb.transact_write_items(TransactItems=[action], ClientRequestToken="counter-token", **options)
        assert error.value.response["Error"]["Code"] == "IdempotentParameterMismatchException"
    changed = copy.deepcopy(action)
    changed["Update"]["ExpressionAttributeValues"][":one"] = {"N": "2"}
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=[changed], ClientRequestToken="counter-token")
    assert error.value.response["Error"]["Code"] == "IdempotentParameterMismatchException"
    assert ddb.get_item(TableName="records", Key=key)["Item"]["n"] == {"N": "1"}
    for other in [client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")]:
        table(other)
        other.transact_write_items(TransactItems=[action], ClientRequestToken="counter-token")
        assert other.get_item(TableName="records", Key=key)["Item"]["n"] == {"N": "1"}
    with sqlite3.connect(database) as db:
        db.execute("UPDATE dynamodb_transactions SET expires=0 WHERE account='000000000000' AND region='us-east-1'")
    ddb.transact_write_items(TransactItems=[changed], ClientRequestToken="counter-token")
    assert ddb.get_item(TableName="records", Key=key)["Item"]["n"] == {"N": "3"}
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM dynamodb_transactions").fetchone()[0] == 3


def test_concurrent_transactions_and_token_replays_apply_once(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "counter"}}
    increment = {"Update": {"TableName": "records", "Key": key, "UpdateExpression": "ADD n :one", "ExpressionAttributeValues": {":one": {"N": "1"}}}}

    def write(index):
        ddb.transact_write_items(TransactItems=[increment], ClientRequestToken=f"request-{index % 6}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(write, range(30)))
    assert ddb.get_item(TableName="records", Key=key)["Item"]["n"] == {"N": "6"}


def test_transactional_read_never_observes_half_of_a_transfer(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for name in ["left", "right"]:
        ddb.put_item(TableName="records", Item={"pk": {"S": name}, "balance": {"N": "100"}})

    def transfer(_):
        ddb.transact_write_items(TransactItems=[{"Update": {"TableName": "records", "Key": {"pk": {"S": name}}, "UpdateExpression": "ADD balance :delta", "ExpressionAttributeValues": {":delta": {"N": delta}}}} for name, delta in [("left", "-1"), ("right", "1")]])

    def observe(_):
        for _ in range(15):
            result = ddb.transact_get_items(TransactItems=[get("records", {"pk": {"S": name}}) for name in ["left", "right"]])
            assert sum(int(item["Item"]["balance"]["N"]) for item in result["Responses"]) == 200

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        writes = [pool.submit(transfer, index) for index in range(20)]
        reads = [pool.submit(observe, index) for index in range(3)]
        for future in writes + reads:
            future.result()
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "left"}})["Item"]["balance"] == {"N": "80"}


def test_transaction_rejects_duplicate_resolved_keys_and_invalid_envelopes(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    arn = table(ddb, kind="N")["TableArn"]
    for actions in [
        [put("records", {"pk": {"N": "1.0"}}), {"Delete": {"TableName": arn, "Key": {"pk": {"N": "1e0"}}}}],
        [put("records", {"pk": {"N": "1"}}), {}],
        [put("records", {"pk": {"N": "1"}}), {"Delete": {"TableName": "records", "Key": {"pk": {"N": "2"}}}, "Put": {"TableName": "records", "Item": {"pk": {"N": "3"}}}}],
        [put("records", {"pk": {"N": str(index)}}) for index in range(101)],
    ]:
        with pytest.raises(ClientError) as error:
            ddb.transact_write_items(TransactItems=actions)
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert "CancellationReasons" not in error.value.response
        assert ddb.scan(TableName="records")["Count"] == 0
    with pytest.raises(ClientError) as error:
        ddb.transact_get_items(TransactItems=[get("records", {"pk": {"N": "1"}}), get(arn, {"pk": {"N": "1.0"}})])
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_transaction_size_limits_count_decoded_items_and_unprojected_reads(emulator):
    _, endpoint, database = emulator()
    ddb = client(endpoint)
    table(ddb)
    # Sixteen equal items total exactly 4 MiB, including names and key bytes.
    items = [{"pk": {"S": f"{index:02}"}, "blob": {"B": b"x" * (262144 - 8)}} for index in range(16)]
    ddb.transact_write_items(TransactItems=[put("records", item) for item in items], ClientRequestToken="exact-limit")
    reads = [get("records", {"pk": item["pk"]}, ProjectionExpression="pk") for item in items]
    assert len(ddb.transact_get_items(TransactItems=reads)["Responses"]) == 16
    too_large = copy.deepcopy(items)
    too_large[-1]["blob"]["B"] += b"x"
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=[put("records", item) for item in too_large], ClientRequestToken="over-limit")
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "15"}})["Item"] == items[-1]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM dynamodb_transactions WHERE token='over-limit'").fetchone()[0] == 0
    ddb.put_item(TableName="records", Item=too_large[-1])
    with pytest.raises(ClientError) as error:
        ddb.transact_get_items(TransactItems=reads)
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert error.value.response["Error"]["Message"] == "Payload in response is too large."


def test_transactions_update_indexes_and_collection_metrics(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    indexed_table(ddb)
    key = {"pk": {"S": "group"}, "sk": {"N": "1"}}
    response = ddb.transact_write_items(TransactItems=[put("records", {**key, "bucket": {"S": "g"}, "rank": {"N": "1"}, "local": {"N": "1"}})], ReturnItemCollectionMetrics="SIZE")
    metrics = response["ItemCollectionMetrics"]["records"]
    assert metrics[0]["ItemCollectionKey"] == {"pk": {"S": "group"}}
    assert metrics[0]["SizeEstimateRangeGB"][0] > 0
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=[{"Update": {"TableName": "records", "Key": key, "UpdateExpression": "SET #rank=:bad", "ExpressionAttributeNames": {"#rank": "rank"}, "ExpressionAttributeValues": {":bad": {"S": "wrong type"}}}}])
    assert error.value.response["CancellationReasons"][0]["Code"] == "ValidationError"
    assert ddb.query(TableName="records", IndexName="by-group", KeyConditionExpression="#bucket=:group", ExpressionAttributeNames={"#bucket": "bucket"}, ExpressionAttributeValues={":group": {"S": "g"}})["Items"][0]["rank"] == {"N": "1"}
    ddb.transact_write_items(TransactItems=[{"Update": {"TableName": "records", "Key": key, "UpdateExpression": "REMOVE #rank", "ExpressionAttributeNames": {"#rank": "rank"}}}])
    assert ddb.scan(TableName="records", IndexName="by-group")["Count"] == 0


def test_transaction_expression_defects_are_request_errors_even_when_condition_fails(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for update in [
        {"UpdateExpression": "SET destField=:unknown"},
        {"UpdateExpression": "SET destField=:one,", "ExpressionAttributeValues": {":one": {"N": "1"}}},
        {"UpdateExpression": "SET destField=:one REMOVE destField", "ExpressionAttributeValues": {":one": {"N": "1"}}},
        {"UpdateExpression": "REMOVE absentField", "ExpressionAttributeValues": {":unused": {"N": "1"}}},
        {"UpdateExpression": "REMOVE absentField", "ExpressionAttributeNames": {"#unused": "field"}},
    ]:
        actions = [put("records", {"pk": {"S": "created"}}), {"Update": {"TableName": "records", "Key": {"pk": {"S": "missing"}}, "ConditionExpression": "attribute_exists(pk)", **update}}]
        with pytest.raises(ClientError) as error:
            ddb.transact_write_items(TransactItems=actions)
        assert error.value.response["Error"]["Code"] == "ValidationException"
        assert "CancellationReasons" not in error.value.response
        assert ddb.scan(TableName="records")["Count"] == 0
    with pytest.raises(ClientError) as error:
        ddb.transact_get_items(TransactItems=[get("records", {"pk": {"S": "missing"}}, ProjectionExpression="pk", ExpressionAttributeNames={"#unused": "field"})])
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_transaction_update_runtime_limits_cancel_and_preserve_existing_data(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "large"}}
    original = {**key, "events": {"L": [{"B": b"x" * 300000}]}}
    ddb.put_item(TableName="records", Item=original)
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=[put("records", {"pk": {"S": "new"}}), {"Update": {"TableName": "records", "Key": key, "UpdateExpression": "SET events=list_append(events,events)"}}])
    assert error.value.response["Error"]["Code"] == "TransactionCanceledException"
    assert [reason["Code"] for reason in error.value.response["CancellationReasons"]] == ["None", "ValidationError"]
    assert ddb.scan(TableName="records")["Items"] == [original]


def test_transactions_accept_100_entries_and_read_holes_preserve_positions(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    items = [{"pk": {"S": str(index)}, "value": {"N": str(index)}} for index in range(100)]
    ddb.transact_write_items(TransactItems=[put("records", item) for item in items])
    result = ddb.transact_get_items(TransactItems=[get("records", {"pk": item["pk"]}) for item in reversed(items)])
    assert result["Responses"] == [{"Item": item} for item in reversed(items)]
    result = ddb.transact_get_items(TransactItems=[get("records", {"pk": {"S": "0"}}, ProjectionExpression="absentField"), get("records", {"pk": {"S": "missing"}}), get("records", {"pk": {"S": "1"}}, ProjectionExpression="pk")])
    assert result["Responses"] == [{}, {}, {"Item": {"pk": {"S": "1"}}}]


def test_transaction_token_matches_set_order_and_survives_table_deletion(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    original = {"pk": {"S": "key"}, "numbers": {"NS": ["1", "2"]}, "document": {"M": {"labels": {"SS": ["b", "a"]}}}}
    ddb.transact_write_items(TransactItems=[put("records", original)], ClientRequestToken="sets-token")
    equivalent = copy.deepcopy(original)
    equivalent["numbers"] = {"NS": ["2.0", "1e0"]}
    equivalent["document"]["M"]["labels"] = {"SS": ["a", "b"]}
    ddb.transact_write_items(TransactItems=[put("records", equivalent)], ClientRequestToken="sets-token")
    assert ddb.get_item(TableName="records", Key={"pk": {"S": "key"}})["Item"] == original
    ddb.delete_table(TableName="records")
    ddb.transact_write_items(TransactItems=[put("records", equivalent)], ClientRequestToken="sets-token")
    assert ddb.list_tables()["TableNames"] == []


def test_transaction_cross_account_arn_and_missing_table_cannot_partially_write(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for other_table, expected in [("missing-table", "ResourceNotFoundException"),
                                  ("arn:aws:dynamodb:us-east-1:111222333444:table/records", "AccessDeniedException")]:
        with pytest.raises(ClientError) as error:
            ddb.transact_write_items(TransactItems=[put("records", {"pk": {"S": "new"}}), put(other_table, {"pk": {"S": "other"}})])
        assert error.value.response["Error"]["Code"] == expected
        assert ddb.scan(TableName="records")["Count"] == 0


def test_transaction_write_quota_counts_request_data_not_existing_item_sizes(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    items = [{"pk": {"S": str(index)}, "blob": {"B": b"x" * 300000}} for index in range(15)]
    ddb.batch_write_item(RequestItems={"records": [{"PutRequest": {"Item": item}} for item in items]})
    ddb.transact_write_items(TransactItems=[{"Update": {"TableName": "records", "Key": {"pk": item["pk"]}, "UpdateExpression": "SET marker=:yes", "ExpressionAttributeValues": {":yes": {"BOOL": True}}}} for item in items])
    assert all(item["marker"] == {"BOOL": True} for page in ddb.get_paginator("scan").paginate(TableName="records") for item in page["Items"])
    ddb.transact_write_items(TransactItems=[{"Delete": {"TableName": "records", "Key": {"pk": item["pk"]}}} for item in items])
    assert ddb.scan(TableName="records")["Count"] == 0
    with pytest.raises(ClientError) as error:
        ddb.transact_write_items(TransactItems=[{"Update": {"TableName": "missing-table", "Key": {"pk": item["pk"]}, "UpdateExpression": "SET #blob=:blob", "ExpressionAttributeNames": {"#blob": "blob"}, "ExpressionAttributeValues": {":blob": item["blob"]}}} for item in items])
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert "4MB" in error.value.response["Error"]["Message"]
