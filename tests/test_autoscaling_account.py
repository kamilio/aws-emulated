from test_autoscaling import client, network
from test_autoscaling_refresh import refresh, record
from test_instances import ec2_client
from test_launch_templates import error


def test_account_settings_limits_scope_persistence_and_refresh_defaults(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setting = {'Name': 'launchBeforeTerminate', 'Value': 'disabled', 'EnforcementType': 'none'}
    assert api.describe_account_settings()['Settings'] == [setting]
    assert api.describe_account_limits()['NumberOfAutoScalingGroups'] == 0
    api.put_account_setting(Name='launchBeforeTerminate', Value='enabled')
    assert api.describe_account_settings(Name='launchBeforeTerminate', MaxRecords=1)['Settings'] == [dict(setting, Value='enabled')]
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111111111111')]:
        assert other.describe_account_settings()['Settings'] == [setting]
    error('ValidationError', api.put_account_setting, Name='other', Value='enabled')
    error('ValidationError', api.put_account_setting, Name='launchBeforeTerminate', Value='true')
    error('ValidationError', api.describe_account_settings, Name='other')
    error('ValidationError', api.describe_account_settings, NextToken='garbage')
    _, subnet, template = network(ec2_client(endpoint))
    api.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=0, MaxSize=2, DesiredCapacity=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['Launch', 'InstanceRefresh'])
    limits = api.describe_account_limits()
    assert {k: limits[k] for k in ['MaxNumberOfAutoScalingGroups', 'MaxNumberOfLaunchConfigurations', 'NumberOfAutoScalingGroups', 'NumberOfLaunchConfigurations']} == dict(MaxNumberOfAutoScalingGroups=500, MaxNumberOfLaunchConfigurations=200, NumberOfAutoScalingGroups=1, NumberOfLaunchConfigurations=0)
    for prefs, expected in [({}, (100, 110)), ({'MinHealthyPercentage': 50}, (50, 100)), ({'MinHealthyPercentage': 80, 'MaxHealthyPercentage': 120}, (80, 120))]:
        result = record(api, refresh(api, Preferences=prefs))
        assert (result['Preferences']['MinHealthyPercentage'], result['Preferences']['MaxHealthyPercentage']) == expected
        api.cancel_instance_refresh(AutoScalingGroupName='workers')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_account_settings()['Settings'] == [dict(setting, Value='enabled')]
    api.put_account_setting(Name='launchBeforeTerminate', Value='disabled')
    result = record(api, refresh(api))
    assert (result['Preferences']['MinHealthyPercentage'], result['Preferences']['MaxHealthyPercentage']) == (90, 100)
