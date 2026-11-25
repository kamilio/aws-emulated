import concurrent.futures

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


def test_set_operands_read_the_original_item_and_preserve_exact_numbers(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "tally": {"N": "9007199254740993"}, "sibling": {"N": "2"}, "record": {"M": {"field.with.dots": {"L": [{"B": b"payload"}]}}}}
    ddb.put_item(TableName="records", Item=original)
    result = ddb.update_item(TableName="records", Key=key,
        UpdateExpression="SET #n=#n+:one, previous=#n, sibling=#n-:two, copied=#record.#literal[0] REMOVE #record",
        ExpressionAttributeNames={"#n": "tally", "#record": "record", "#literal": "field.with.dots"},
        ExpressionAttributeValues={":one": {"N": "1"}, ":two": {"N": "2"}}, ReturnValues="ALL_NEW")
    assert result["Attributes"] == {**key, "tally": {"N": "9007199254740994"}, "previous": {"N": "9007199254740993"}, "sibling": {"N": "9007199254740991"}, "copied": {"B": b"payload"}}
    result = ddb.update_item(TableName="records", Key=key, UpdateExpression="SET #n=sibling, sibling=#n", ExpressionAttributeNames={"#n": "tally"}, ReturnValues="UPDATED_OLD")
    assert result["Attributes"] == {"tally": {"N": "9007199254740994"}, "sibling": {"N": "9007199254740991"}}
    current = ddb.get_item(TableName="records", Key=key)["Item"]
    assert current["tally"] == {"N": "9007199254740991"}
    assert current["sibling"] == {"N": "9007199254740994"}


def test_if_not_exists_and_list_append_work_on_new_and_existing_items(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    request = dict(TableName="records", Key=key,
        UpdateExpression="SET #n=if_not_exists(#n,:zero)+:one, events=list_append(if_not_exists(events,:empty),:next), marker=if_not_exists(marker,:marker)",
        ExpressionAttributeNames={"#n": "count"},
        ExpressionAttributeValues={":zero": {"N": "0"}, ":one": {"N": "1"}, ":empty": {"L": []}, ":next": {"L": [{"S": "first"}]}, ":marker": {"NULL": True}}, ReturnValues="ALL_NEW")
    first = ddb.update_item(**request)["Attributes"]
    assert first == {**key, "count": {"N": "1"}, "events": {"L": [{"S": "first"}]}, "marker": {"NULL": True}}
    request["ExpressionAttributeValues"][":next"] = {"L": [{"S": "second"}]}
    request["ExpressionAttributeValues"][":marker"] = {"BOOL": True}
    second = ddb.update_item(**request)["Attributes"]
    assert second == {**first, "count": {"N": "2"}, "events": {"L": [{"S": "first"}, {"S": "second"}]}}
    prepended = ddb.update_item(TableName="records", Key=key, UpdateExpression="SET events=list_append(:prefix,events)", ExpressionAttributeValues={":prefix": {"L": [{"N": "1.00"}]}}, ReturnValues="UPDATED_NEW")["Attributes"]
    assert prepended == {"events": {"L": [{"N": "1"}, {"S": "first"}, {"S": "second"}]}}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ddb.get_item(TableName="records", Key=key)["Item"] == {**second, **prepended}


def test_concurrent_set_tally_and_appends_are_atomic(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}

    def update(index):
        return ddb.update_item(TableName="records", Key=key,
            UpdateExpression="SET #n=if_not_exists(#n,:zero)+:one, events=list_append(if_not_exists(events,:empty),:next)",
            ExpressionAttributeNames={"#n": "count"}, ExpressionAttributeValues={":zero": {"N": "0"}, ":one": {"N": "1"}, ":empty": {"L": []}, ":next": {"L": [{"N": str(index)}]}}, ReturnValues="UPDATED_NEW")["Attributes"]["count"]["N"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(update, range(30)))
    assert {int(value) for value in results} == set(range(1, 31))
    current = ddb.get_item(TableName="records", Key=key)["Item"]
    assert current["count"] == {"N": "30"}
    assert sorted(int(value["N"]) for value in current["events"]["L"]) == list(range(30))


def test_invalid_set_expressions_roll_back_the_entire_write(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "tally": {"N": "9e+125"}, "text": {"S": "text"}}
    ddb.put_item(TableName="records", Item=original)
    for expression, values in [
        ("SET changed=:one, bad=absentField", {":one": {"N": "1"}}),
        ("SET changed=:one, bad=:one+:text", {":one": {"N": "1"}, ":text": {"S": "text"}}),
        ("SET changed=:one, bad=list_append(:one,:one)", {":one": {"N": "1"}}),
        ("SET changed=:one, bad=list_append(:list,absentField)", {":one": {"N": "1"}, ":list": {"L": []}}),
        ("SET tally=tally+:large", {":large": {"N": "9e125"}}),
        ("SET tally=:big+:small", {":big": {"N": "12345678901234567890123456789012345678"}, ":small": {"N": "0.1"}}),
        ("SET tally=:tiny-:smaller", {":tiny": {"N": "1.1e-130"}, ":smaller": {"N": "1e-130"}}),
        ("SET tally=:one+:one+:one", {":one": {"N": "1"}}),
        ("SET tally=if_not_exists(:one,:one)", {":one": {"N": "1"}}),
        ("SET tally=if_not_exists(tally,:missing)", {}),
        ("SET tally=size(tally)", {}),
        ("SET tally=:one SET sibling=:one", {":one": {"N": "1"}}),
        ("SET tally=:one,", {":one": {"N": "1"}}),
        ("SET tally=IF_NOT_EXISTS(tally,:one)", {":one": {"N": "1"}}),
        ("SET tally=:one REMOVE tally", {":one": {"N": "1"}}),
        ("ADD tally text", {}),
        ("SET count=:one", {":one": {"N": "1"}}),
    ]:
        request = dict(TableName="records", Key=key, UpdateExpression=expression)
        if values:
            request["ExpressionAttributeValues"] = values
        with pytest.raises(ClientError) as error:
            ddb.update_item(**request)
        assert error.value.response["Error"]["Code"] == "ValidationException", expression
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original, expression


def test_operand_conditions_and_item_size_failures_preserve_existing_data(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "tally": {"N": "1"}, "events": {"L": [{"B": b"x" * 300000}]}}
    ddb.put_item(TableName="records", Item=original)
    with pytest.raises(ClientError) as error:
        ddb.update_item(TableName="records", Key=key, UpdateExpression="SET tally=tally+:one", ConditionExpression="tally=:old", ExpressionAttributeValues={":one": {"N": "1"}, ":old": {"N": "2"}})
    assert error.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    with pytest.raises(ClientError) as error:
        ddb.update_item(TableName="records", Key=key, UpdateExpression="SET events=list_append(events,events)")
    assert error.value.response["Error"]["Code"] == "ValidationException"
    assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    ddb.update_item(TableName="records", Key=key, UpdateExpression="SET tally=tally+:one", ConditionExpression="tally=:old", ExpressionAttributeValues={":one": {"N": "1"}, ":old": {"N": "1"}})
    assert ddb.get_item(TableName="records", Key=key)["Item"]["tally"] == {"N": "2"}


def test_nested_map_and_list_updates_return_only_selected_paths(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "document": {"M": {"nested": {"M": {"score": {"N": "1"}, "keep": {"S": "preserved"}}}, "field.with.dots": {"S": "literal"}, "obsolete": {"BOOL": True}}}, "events": {"L": [{"M": {"score": {"N": "2"}, "keep": {"S": "preserved"}}}, {"S": "tail"}]}}
    ddb.put_item(TableName="records", Item=original)
    update = dict(TableName="records", Key=key,
        UpdateExpression="SET #doc.nested.score=#doc.nested.score+:one, events[0].score=:score, #doc.#literal=:literal REMOVE #doc.obsolete",
        ExpressionAttributeNames={"#doc": "document", "#literal": "field.with.dots"},
        ExpressionAttributeValues={":one": {"N": "1"}, ":score": {"N": "3"}, ":literal": {"S": "replacement"}})
    old = ddb.update_item(**update, ReturnValues="UPDATED_OLD")["Attributes"]
    assert old == {"document": {"M": {"nested": {"M": {"score": {"N": "1"}}}, "field.with.dots": {"S": "literal"}, "obsolete": {"BOOL": True}}}, "events": {"L": [{"M": {"score": {"N": "2"}}}]}}
    new = ddb.update_item(**update, ReturnValues="UPDATED_NEW")["Attributes"]
    assert new == {"document": {"M": {"nested": {"M": {"score": {"N": "3"}}}, "field.with.dots": {"S": "replacement"}}}, "events": {"L": [{"M": {"score": {"N": "3"}}}]}}
    process.kill()
    process.wait(timeout=10)
    emulator()
    current = ddb.get_item(TableName="records", Key=key)["Item"]
    assert current["document"]["M"]["nested"]["M"]["keep"] == {"S": "preserved"}
    assert current["events"]["L"][0]["M"]["keep"] == {"S": "preserved"}
    assert current["events"]["L"][1] == {"S": "tail"}


@pytest.mark.parametrize("expression, expected, returned", [
    ("REMOVE events[0] SET events[2]=:x", ["b", "X", "d", "e"], ["b", "d"]),
    ("REMOVE events[3], events[1]", ["a", "c", "e"], ["c"]),
    ("REMOVE events[0], events[2], events[4]", ["b", "d"], ["b"]),
    ("SET events[9]=:x, events[7]=:y REMOVE events[0]", ["b", "c", "d", "e", "Y", "X"], ["b"]),
    ("SET events[5]=:x", ["a", "b", "c", "d", "e", "X"], ["X"]),
    ("SET events[99]=:x", ["a", "b", "c", "d", "e", "X"], None),
    ("SET events[99]=:x REMOVE events[5]", ["a", "b", "c", "d", "e", "X"], ["X"]),
])
def test_list_updates_use_original_indices_and_sorted_appends(emulator, expression, expected, returned):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    ddb.put_item(TableName="records", Item={**key, "events": {"L": [{"S": letter} for letter in "abcde"]}})
    values = {name: {"S": value} for name, value in [(":x", "X"), (":y", "Y")] if name in expression}
    request = dict(TableName="records", Key=key, UpdateExpression=expression, ReturnValues="UPDATED_NEW")
    if values:
        request["ExpressionAttributeValues"] = values
    response = ddb.update_item(**request)
    assert ddb.get_item(TableName="records", Key=key)["Item"]["events"] == {"L": [{"S": letter} for letter in expected]}
    if returned is None:
        assert "Attributes" not in response
    else:
        assert response["Attributes"] == {"events": {"L": [{"S": letter} for letter in returned]}}


def test_invalid_nested_paths_overlap_and_primary_key_changes_are_atomic(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "document": {"M": {"score": {"N": "1"}}}, "events": {"L": [{"S": "a"}]}, "scalar": {"S": "text"}}
    ddb.put_item(TableName="records", Item=original)
    for expression in [
        "SET newField=:one, absentField.nested=:one",
        "SET newField=:one, #doc.absentField.nested=:one",
        "SET newField=:one, scalar.nested=:one",
        "SET newField=:one, events[2].nested=:one",
        "SET newField=:one, #doc[0]=:one",
        "SET newField=:one, pk.nested=:one",
        "SET #doc=:one, #doc.score=:one",
        "SET #doc.score=:one REMOVE #doc",
        "SET events[0]=:one REMOVE events[0]",
        "SET #doc.score=:one, #alias.score=:one",
        "SET newField=:one REMOVE absentField.nested",
        "SET newField=:one REMOVE events[10].nested",
        "ADD #doc.score :one",
        "DELETE #doc.score :one",
    ]:
        names = {name: "document" for name in ["#doc", "#alias"] if name in expression}
        with pytest.raises(ClientError) as error:
            ddb.update_item(TableName="records", Key=key, UpdateExpression=expression, ExpressionAttributeValues={":one": {"N": "1"}}, **({"ExpressionAttributeNames": names} if names else {}))
        assert error.value.response["Error"]["Code"] == "ValidationException", expression
        assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    ddb.update_item(TableName="records", Key=key, UpdateExpression="REMOVE absentField, #doc.absentField, events[10]", ExpressionAttributeNames={"#doc": "document"})
    assert ddb.get_item(TableName="records", Key=key)["Item"] == original
    with pytest.raises(ClientError):
        ddb.update_item(TableName="records", Key={"pk": {"S": "new"}}, UpdateExpression="SET events[0]=:one", ExpressionAttributeValues={":one": {"N": "1"}})
    assert "Item" not in ddb.get_item(TableName="records", Key={"pk": {"S": "new"}})


def test_nested_list_removals_preserve_sibling_original_indices(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    original = {**key, "events": {"L": [{"L": [{"S": "a"}, {"S": "b"}]}, {"L": [{"S": "c"}, {"S": "d"}]}]}}
    ddb.put_item(TableName="records", Item=original)
    result = ddb.update_item(TableName="records", Key=key, UpdateExpression="REMOVE events[0], events[1][0] SET events[1][1]=:v", ExpressionAttributeValues={":v": {"S": "X"}}, ReturnValues="ALL_NEW")
    assert result["Attributes"] == {**key, "events": {"L": [{"L": [{"S": "X"}]}]}}
