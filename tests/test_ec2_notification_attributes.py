import os

from test_ec2_acls import client, failure


def test_notification_attributes_incremental_scope_and_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    empty = {"IncludeAllTagsOfInstance": False, "InstanceTagKeys": []}
    assert ec2.describe_instance_event_notification_attributes()["InstanceTagAttribute"] == empty
    result = ec2.register_instance_event_notification_attributes(
        InstanceTagAttribute={"InstanceTagKeys": ["Name", "team", "Name"]}
    )["InstanceTagAttribute"]
    assert result == {"IncludeAllTagsOfInstance": False, "InstanceTagKeys": ["Name", "team"]}
    ec2.register_instance_event_notification_attributes(
        InstanceTagAttribute={"InstanceTagKeys": ["team", "environment"]}
    )
    result = ec2.deregister_instance_event_notification_attributes(
        InstanceTagAttribute={"InstanceTagKeys": ["team", "absent"]}
    )["InstanceTagAttribute"]
    assert result == {"IncludeAllTagsOfInstance": False, "InstanceTagKeys": ["Name", "environment"]}
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        assert other.describe_instance_event_notification_attributes()["InstanceTagAttribute"] == empty
        other.register_instance_event_notification_attributes(InstanceTagAttribute={"InstanceTagKeys": ["isolated"]})
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    assert ec2.describe_instance_event_notification_attributes()["InstanceTagAttribute"] == result
    all_tags = ec2.register_instance_event_notification_attributes(
        InstanceTagAttribute={"IncludeAllTagsOfInstance": True}
    )["InstanceTagAttribute"]
    assert all_tags == {"IncludeAllTagsOfInstance": True, "InstanceTagKeys": []}
    assert ec2.describe_instance_event_notification_attributes()["InstanceTagAttribute"] == all_tags
    result = ec2.deregister_instance_event_notification_attributes(
        InstanceTagAttribute={"IncludeAllTagsOfInstance": False}
    )["InstanceTagAttribute"]
    assert result == empty
    result = ec2.register_instance_event_notification_attributes(
        InstanceTagAttribute={"InstanceTagKeys": ["new"]}
    )["InstanceTagAttribute"]
    assert result == {"IncludeAllTagsOfInstance": False, "InstanceTagKeys": ["new"]}


def test_notification_attributes_validation_is_atomic(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    expected = ec2.register_instance_event_notification_attributes(
        InstanceTagAttribute={"InstanceTagKeys": ["existing"]}
    )["InstanceTagAttribute"]
    for operation, attributes in [
        (ec2.register_instance_event_notification_attributes, {}),
        (ec2.deregister_instance_event_notification_attributes, {}),
        (ec2.register_instance_event_notification_attributes, {"IncludeAllTagsOfInstance": False}),
        (ec2.deregister_instance_event_notification_attributes, {"IncludeAllTagsOfInstance": True}),
        (ec2.register_instance_event_notification_attributes, {"IncludeAllTagsOfInstance": True, "InstanceTagKeys": ["new"]}),
        (ec2.deregister_instance_event_notification_attributes, {"IncludeAllTagsOfInstance": False, "InstanceTagKeys": ["existing"]}),
        (ec2.register_instance_event_notification_attributes, {"InstanceTagKeys": ["new", ""]}),
    ]:
        failure("InvalidParameterValue", operation, InstanceTagAttribute=attributes)
        assert ec2.describe_instance_event_notification_attributes()["InstanceTagAttribute"] == expected
