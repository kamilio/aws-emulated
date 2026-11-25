import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


def test_nested_projection_is_consistent_across_get_batch_query_and_scan(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    key = {"pk": {"S": "key"}}
    item = {**key, "document": {"M": {"field.with.dots": {"M": {"score": {"N": "2"}, "secret": {"S": "exclude"}}}, "emptyMap": {"M": {}}}}, "events": {"L": [{"S": "first"}, {"M": {"score": {"N": "5"}, "secret": {"S": "exclude"}}}, {"S": "last"}]}}
    ddb.put_item(TableName="records", Item=item)
    options = dict(ProjectionExpression="events[2], events[1].score, #doc.#literal.score, #doc.emptyMap, events[9], #doc.absentField, pk", ExpressionAttributeNames={"#doc": "document", "#literal": "field.with.dots"})
    expected = {**key, "document": {"M": {"field.with.dots": {"M": {"score": {"N": "2"}}}, "emptyMap": {"M": {}}}}, "events": {"L": [{"M": {"score": {"N": "5"}}}, {"S": "last"}]}}
    assert ddb.get_item(TableName="records", Key=key, **options)["Item"] == expected
    assert ddb.batch_get_item(RequestItems={"records": {"Keys": [key], **options}})["Responses"]["records"] == [expected]
    assert ddb.scan(TableName="records", **options)["Items"] == [expected]
    assert ddb.query(TableName="records", KeyConditionExpression="pk=:pk", ExpressionAttributeValues={":pk": {"S": "key"}}, **options)["Items"] == [expected]
    assert ddb.get_item(TableName="records", Key=key, ProjectionExpression="events[99], events[0].absentField")["Item"] == {}
    assert ddb.get_item(TableName="records", Key=key)["Item"] == item


@pytest.mark.parametrize("expression", ["", "pk,", "pk + pk", "pk,pk", "document,document.score", "events[1],events[1].score", "events[-1]", "events[1.5]", "events[999999999999999999999999999]", "count", "#unknown", "events" + ".leaf" * 33])
def test_invalid_projections_fail_even_without_matching_items(emulator, expression):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    table(ddb)
    for operation, arguments in [
        (ddb.get_item, {"Key": {"pk": {"S": "absent"}}}),
        (ddb.scan, {}),
        (ddb.query, {"KeyConditionExpression": "pk=:pk", "ExpressionAttributeValues": {":pk": {"S": "absent"}}}),
    ]:
        with pytest.raises(ClientError) as error:
            operation(TableName="records", ProjectionExpression=expression, **arguments)
        assert error.value.response["Error"]["Code"] == "ValidationException"


def test_nested_gsi_projections_enforce_projected_root_attributes(emulator):
    _, endpoint, _ = emulator()
    ddb = client(endpoint)
    ddb.create_table(TableName="records", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}], AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "gpk", "AttributeType": "S"}], BillingMode="PAY_PER_REQUEST", GlobalSecondaryIndexes=[{"IndexName": "by-group", "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["document"]}}])
    ddb.put_item(TableName="records", Item={"pk": {"S": "key"}, "gpk": {"S": "group"}, "document": {"M": {"score": {"N": "2"}, "secret": {"S": "exclude"}}}, "hidden": {"M": {"score": {"N": "3"}}}})
    for operation, arguments in [(ddb.query, {"KeyConditionExpression": "gpk=:gpk", "ExpressionAttributeValues": {":gpk": {"S": "group"}}}), (ddb.scan, {})]:
        result = operation(TableName="records", IndexName="by-group", ProjectionExpression="#doc.score", ExpressionAttributeNames={"#doc": "document"}, **arguments)
        assert result["Items"] == [{"document": {"M": {"score": {"N": "2"}}}}]
        with pytest.raises(ClientError) as error:
            operation(TableName="records", IndexName="by-group", ProjectionExpression="hidden.score", **arguments)
        assert error.value.response["Error"]["Code"] == "ValidationException"
