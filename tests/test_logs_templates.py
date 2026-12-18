import itertools

import pytest
from botocore.exceptions import ClientError

from test_ssm import client


def test_configuration_templates_match_delivery_defaults(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    templates = logs.describe_configuration_templates(service="events")["configurationTemplates"]
    combinations = set(itertools.product(("ERROR_LOGS", "INFO_LOGS", "TRACE_LOGS"), ("CWL", "S3", "FH")))
    assert len(templates) == len(combinations)
    assert {(template["logType"], template["deliveryDestinationType"]) for template in templates} == combinations
    destinations = {
        "CWL": "arn:aws:logs:us-east-1:000000000000:log-group:target",
        "S3": "arn:aws:s3:::template-delivery",
        "FH": "arn:aws:firehose:us-east-1:000000000000:deliverystream/target",
    }
    fields = ["resource_arn", "message_timestamp_ms", "event_bus_name", "request_id", "event_id", "invocation_id", "message_type", "log_level", "details", "error"]
    for index, template in enumerate(templates):
        assert template["service"] == "events"
        assert template["resourceType"] == "event-bus"
        defaults = template["defaultDeliveryConfigValues"]
        assert defaults["recordFields"] == fields
        name = f"template-{index}"
        logs.put_delivery_source(name=name, resourceArn=f"arn:aws:events:us-east-1:000000000000:event-bus/{name}", logType=template["logType"])
        destination = logs.put_delivery_destination(name=name, outputFormat="json", deliveryDestinationConfiguration={"destinationResourceArn": destinations[template["deliveryDestinationType"]]})["deliveryDestination"]
        delivery = logs.create_delivery(deliverySourceName=name, deliveryDestinationArn=destination["arn"])["delivery"]
        assert delivery["recordFields"] == defaults["recordFields"]
        if template["deliveryDestinationType"] == "S3":
            assert defaults["s3DeliveryConfiguration"]["suffixPath"] == "{region}/{yyyy}/{MM}/{dd}/{HH}/"
            assert delivery["s3DeliveryConfiguration"] == defaults["s3DeliveryConfiguration"]


def test_configuration_template_filters_and_pagination(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    templates = logs.describe_configuration_templates(service="events")["configurationTemplates"]
    for filters in (
        {"logTypes": ["ERROR_LOGS"]},
        {"logTypes": ["INFO_LOGS", "TRACE_LOGS"]},
        {"resourceTypes": ["event-bus"]},
        {"deliveryDestinationTypes": ["S3", "FH"]},
        {"logTypes": ["TRACE_LOGS"], "resourceTypes": ["event-bus"], "deliveryDestinationTypes": ["CWL"]},
        {"logTypes": ["UNKNOWN"]},
        {"resourceTypes": ["unknown"]},
    ):
        expected = [template for template in templates if all(template[key[:-1]] in values for key, values in filters.items())]
        response = logs.describe_configuration_templates(service="events", **filters)
        assert response["configurationTemplates"] == expected
        assert "nextToken" not in response
    assert logs.describe_configuration_templates(service="unknown")["configurationTemplates"] == []
    for filters in ({"service": "events"}, {"service": "events", "logTypes": ["ERROR_LOGS", "TRACE_LOGS"], "deliveryDestinationTypes": ["S3", "FH"]}):
        expected = logs.describe_configuration_templates(**filters)["configurationTemplates"]
        collected, tokens = [], set()
        arguments = dict(filters, limit=1)
        for _ in range(len(expected)):
            page = logs.describe_configuration_templates(**arguments)
            assert len(page["configurationTemplates"]) == 1
            collected.extend(page["configurationTemplates"])
            if "nextToken" not in page:
                break
            assert page["nextToken"] not in tokens
            tokens.add(page["nextToken"])
            arguments["nextToken"] = page["nextToken"]
        assert collected == expected
        assert "nextToken" not in page


def test_configuration_templates_reject_invalid_limits_and_tokens(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    for arguments, code in (({"limit": 51}, "ValidationException"), ({"nextToken": "not-a-valid-token"}, "InvalidParameterException")):
        with pytest.raises(ClientError) as error:
            logs.describe_configuration_templates(**arguments)
        assert error.value.response["Error"]["Code"] == code


def test_cloudfront_standard_v2_defaults_and_bucket_prefix(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs", account="123456789012")
    templates = logs.describe_configuration_templates(
        service="cloudfront", resourceTypes=["distribution"], logTypes=["ACCESS_LOGS"]
    )["configurationTemplates"]
    assert {t["deliveryDestinationType"] for t in templates} == {"CWL", "FH", "S3"}
    for template in templates:
        assert ("parquet" in template["allowedOutputFormats"]) == (template["deliveryDestinationType"] == "S3")
        fields = template["defaultDeliveryConfigValues"]["recordFields"]
        assert len(fields) == 35 and fields[-2:] == ["c-country", "cache-behavior-path-pattern"]
        allowed = [f["name"] for f in template["allowedFields"]]
        assert len(allowed) == len(set(allowed))
        assert set(fields + ["origin-fbl", "cmcd-version"]) <= set(allowed)
    s3 = next(t for t in templates if t["deliveryDestinationType"] == "S3")
    assert "DistributionId" in s3["allowedSuffixPathFields"]
    defaults = s3["defaultDeliveryConfigValues"]
    assert defaults["s3DeliveryConfiguration"]["suffixPath"] == "AWSLogs/123456789012/CloudFront"
    logs.put_delivery_source(name="cdn", resourceArn="arn:aws:cloudfront::123456789012:distribution/E1234", logType="ACCESS_LOGS")
    for name, prefix in [("bare", ""), ("prefixed", "/custom"), ("override", "")]:
        destination = logs.put_delivery_destination(
            name=name, outputFormat="w3c",
            deliveryDestinationConfiguration={"destinationResourceArn": "arn:aws:s3:::my-logs" + prefix},
        )["deliveryDestination"]
        settings = {}
        if name == "override":
            settings = dict(recordFields=["date", "time"], fieldDelimiter="|",
                            s3DeliveryConfiguration={"suffixPath": "{DistributionId}/{yyyy}/"})
        delivery = logs.create_delivery(deliverySourceName="cdn", deliveryDestinationArn=destination["arn"], **settings)["delivery"]
        assert delivery["recordFields"] == settings.get("recordFields", defaults["recordFields"])
        assert delivery["fieldDelimiter"] == settings.get("fieldDelimiter", "\t")
        expected = {"bare": "AWSLogs/123456789012/CloudFront", "prefixed": "", "override": "{DistributionId}/{yyyy}/"}
        assert delivery["s3DeliveryConfiguration"]["suffixPath"] == expected[name]


def test_template_page_scope_and_catalog(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    page = logs.describe_configuration_templates(limit=2)
    rest = logs.describe_configuration_templates(nextToken=page["nextToken"])
    assert len(page["configurationTemplates"] + rest["configurationTemplates"]) == 12
    with pytest.raises(ClientError) as error:
        logs.describe_configuration_templates(nextToken=page["nextToken"], service="events")
    assert error.value.response["Error"]["Code"] == "InvalidParameterException"
    for filters in (dict(resourceTypes=["a:b"]), dict(logTypes=["bad-log"]), dict(deliveryDestinationTypes=["unknown"])):
        with pytest.raises(ClientError) as error:
            logs.describe_configuration_templates(**filters)
        assert error.value.response["Error"]["Code"] == "ValidationException"


def test_incompatible_cloudfront_deliveries_leave_no_records(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    logs.put_delivery_source(name="cdn", resourceArn="arn:aws:cloudfront::000000000000:distribution/E1234", logType="ACCESS_LOGS")
    for name, settings in [
        ("traces", {"deliveryDestinationType": "XRAY"}),
        ("columnar", {"outputFormat": "parquet", "deliveryDestinationConfiguration": {
            "destinationResourceArn": "arn:aws:logs:us-east-1:000000000000:log-group:target"}}),
    ]:
        dest = logs.put_delivery_destination(name=name, **settings)["deliveryDestination"]
        with pytest.raises(ClientError) as error:
            logs.create_delivery(deliverySourceName="cdn", deliveryDestinationArn=dest["arn"])
        assert error.value.response["Error"]["Code"] == "ValidationException"
    assert logs.describe_deliveries()["deliveries"] == []


def test_s3_suffix_variables_checked_before_replacing_delivery(emulator):
    _, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    destination = logs.put_delivery_destination(name="archive", deliveryDestinationConfiguration={
        "destinationResourceArn": "arn:aws:s3:::archive"})["deliveryDestination"]
    for service, arn, log_type, wrong in [
        ("events", "arn:aws:events:us-east-1:000000000000:event-bus/orders", "TRACE_LOGS", "{DistributionId}"),
        ("cloudfront", "arn:aws:cloudfront::000000000000:distribution/E1234", "ACCESS_LOGS", "{eventbusname}"),
    ]:
        template, = logs.describe_configuration_templates(
            service=service, logTypes=[log_type], deliveryDestinationTypes=["S3"])["configurationTemplates"]
        logs.put_delivery_source(name=service, resourceArn=arn, logType=log_type)
        link = dict(deliverySourceName=service, deliveryDestinationArn=destination["arn"])
        for invalid in [wrong, "{bad}", "{yyyy", "yyyy}", "{{dd}}"]:
            with pytest.raises(ClientError, match="ValidationException"):
                logs.create_delivery(**link, s3DeliveryConfiguration={"suffixPath": invalid})
        suffix = "/".join("{" + key + "}" for key in template["allowedSuffixPathFields"])
        delivery = logs.create_delivery(**link, s3DeliveryConfiguration={"suffixPath": suffix})["delivery"]
        with pytest.raises(ClientError, match="ValidationException"):
            logs.update_delivery_configuration(id=delivery["id"], recordFields=["changed"],
                                               s3DeliveryConfiguration={"suffixPath": wrong})
        assert logs.get_delivery(id=delivery["id"])["delivery"] == delivery


def test_xray_delivery_role_round_trip_and_replacement(emulator):
    process, endpoint, _ = emulator()
    logs = client(endpoint, "logs")
    role = "arn:aws:iam::000000000000:role/local/traces"
    args = dict(name="traces", deliveryDestinationType="XRAY")
    dest = logs.put_delivery_destination(**args, roleArn=role)["deliveryDestination"]
    assert dest["roleArn"] == role
    process.terminate()
    process.wait(timeout=15)
    emulator()
    for invalid in [dict(args, roleArn="invalid"), dict(name="traces", roleArn=role,
                    deliveryDestinationConfiguration={"destinationResourceArn": "arn:aws:s3:::archive"})]:
        with pytest.raises(ClientError, match="ValidationException"):
            logs.put_delivery_destination(**invalid)
    assert logs.get_delivery_destination(name="traces")["deliveryDestination"] == dest
    assert logs.describe_delivery_destinations(names=["traces"])["deliveryDestinations"] == [dest]
    assert "roleArn" not in logs.put_delivery_destination(**args)["deliveryDestination"]
