"""Native SNS data protection policy metadata, using synthetic identifiers only."""

import json

import pytest
from botocore.exceptions import ClientError

from test_sns import client


def policy(name="local-data-policy"):
    return json.dumps({
        "Name": name,
        "Description": "Synthetic local policy",
        "Version": "2021-06-01",
        "Statement": [{
            "Sid": "deny-sensitive-input",
            "DataDirection": "Inbound",
            "Principal": ["*"],
            "DataIdentifier": ["arn:aws:dataprotection::aws:data-identifier/EmailAddress"],
            "Operation": {"Deny": {}},
        }],
    })


def test_data_policy_create_replace_restart_and_recreate(emulator):
    process, endpoint, _ = emulator()
    sns = client(endpoint, "sns")
    initial = policy()
    arn = sns.create_topic(Name="data-policy", DataProtectionPolicy=initial)["TopicArn"]
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(initial)
    access_policy = sns.get_topic_attributes(TopicArn=arn)["Attributes"]["Policy"]

    replacement = policy("replacement")
    sns.put_data_protection_policy(ResourceArn=arn, DataProtectionPolicy=replacement)
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(replacement)
    assert sns.get_topic_attributes(TopicArn=arn)["Attributes"]["Policy"] == access_policy
    assert sns.create_topic(Name="data-policy")["TopicArn"] == arn
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(replacement)

    process.kill()
    process.wait(timeout=10)
    emulator()
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(replacement)

    sns.delete_topic(TopicArn=arn)
    for operation, arguments in [
        (sns.get_data_protection_policy, {}),
        (sns.put_data_protection_policy, {"DataProtectionPolicy": initial}),
    ]:
        with pytest.raises(ClientError) as error:
            operation(ResourceArn=arn, **arguments)
        assert error.value.response["Error"]["Code"] == "NotFound"
    assert sns.create_topic(Name="data-policy")["TopicArn"] == arn
    assert not sns.get_data_protection_policy(ResourceArn=arn).get("DataProtectionPolicy")
    sns.put_data_protection_policy(ResourceArn=arn, DataProtectionPolicy=initial)
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(initial)


def test_data_policy_invalid_json_is_atomic(emulator):
    _, endpoint, _ = emulator()
    sns = client(endpoint, "sns")
    saved = policy()
    arn = sns.create_topic(Name="valid-data-policy", DataProtectionPolicy=saved)["TopicArn"]
    for index, invalid in enumerate(["not-json", '{"Name":', '{"Name":"trailing"} junk']):
        with pytest.raises(ClientError) as error:
            sns.put_data_protection_policy(ResourceArn=arn, DataProtectionPolicy=invalid)
        assert error.value.response["Error"]["Code"] == "InvalidParameter"
        assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(saved)
        with pytest.raises(ClientError) as error:
            sns.create_topic(Name=f"invalid-data-policy-{index}", DataProtectionPolicy=invalid)
        assert error.value.response["Error"]["Code"] == "InvalidParameter"
    assert sns.list_topics()["Topics"] == [{"TopicArn": arn}]


def test_data_policy_can_be_added_after_topic_creation(emulator):
    _, endpoint, _ = emulator()
    sns = client(endpoint, "sns")
    arn = sns.create_topic(Name="initially-no-policy")["TopicArn"]
    assert not sns.get_data_protection_policy(ResourceArn=arn).get("DataProtectionPolicy")
    document = policy()
    sns.put_data_protection_policy(ResourceArn=arn, DataProtectionPolicy=document)
    assert json.loads(sns.get_data_protection_policy(ResourceArn=arn)["DataProtectionPolicy"]) == json.loads(document)
    sns.put_data_protection_policy(ResourceArn=arn, DataProtectionPolicy="")
    assert not sns.get_data_protection_policy(ResourceArn=arn).get("DataProtectionPolicy")


def test_policy_structure_size_and_fifo(emulator):
    _, endpoint, _ = emulator()
    sns = client(endpoint, "sns")
    arn = sns.create_topic(Name="policy-limits")["TopicArn"]
    fifo = sns.create_topic(Name="policy.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]
    for topic, raw in [(fifo, policy()), (arn, policy("x" * 30720)), (arn, "{}"),
                       (arn, policy().replace("Inbound", "wrong"))]:
        with pytest.raises(ClientError) as error:
            sns.put_data_protection_policy(ResourceArn=topic, DataProtectionPolicy=raw)
        assert error.value.response["Error"]["Code"] == "InvalidParameter"
