import sqlite3

from test_launch_templates import error
from test_ssm import client


TIER = '/ssm/parameter-store/default-parameter-tier'
THROUGHPUT = '/ssm/parameter-store/high-throughput-enabled'


def test_parameter_store_settings_scope_reset_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    for key, default, value in [(TIER, 'Standard', 'Advanced'), (THROUGHPUT, 'false', 'true')]:
        initial = api.get_service_setting(SettingId=key)['ServiceSetting']
        assert initial['SettingValue'] == default and initial['Status'] == 'Default'
        assert initial['ARN'].endswith(':servicesetting' + key)
        api.update_service_setting(SettingId=initial['ARN'], SettingValue=value)
        current = api.get_service_setting(SettingId=key)['ServiceSetting']
        assert current['SettingValue'] == value and current['Status'] == 'Customized'
        assert current['LastModifiedDate'] and current['LastModifiedUser']
        error('ValidationException', api.update_service_setting, SettingId=key, SettingValue='invalid')
        assert api.get_service_setting(SettingId=key)['ServiceSetting'] == current
        for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
            assert other.get_service_setting(SettingId=key)['ServiceSetting']['SettingValue'] == default
            error('ServiceSettingNotFound', other.get_service_setting, SettingId=initial['ARN'])
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.put_parameter(Name='list', Type='StringList', Value='a,b')['Tier'] == 'Advanced'
    assert api.put_parameter(Name='override', Type='String', Value='x', Tier='Standard')['Tier'] == 'Standard'
    for key in (TIER, THROUGHPUT):
        result = api.reset_service_setting(SettingId=key)['ServiceSetting']
        assert result['Status'] == 'Default'
        assert api.get_service_setting(SettingId=key)['ServiceSetting'] == result
    assert api.put_parameter(Name='list', Value='c,d', Overwrite=True)['Tier'] == 'Advanced'
    assert api.put_parameter(Name='new', Type='String', Value='x')['Tier'] == 'Standard'


def test_intelligent_tiering_utf8_size_history_and_atomic_downgrade(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.update_service_setting(SettingId=TIER, SettingValue='Intelligent-Tiering')
    small = 'é' * 2048
    large = small * 2
    assert api.put_parameter(Name='small', Type='String', Value=small)['Tier'] == 'Standard'
    assert api.put_parameter(Name='large', Type='String', Value=large)['Tier'] == 'Advanced'
    error('ParameterLimitExceeded', api.put_parameter, Name='small', Overwrite=True, Value=small + 'x')
    assert api.put_parameter(Name='small', Value=small + 'x', Overwrite=True, Tier='Intelligent-Tiering')['Tier'] == 'Advanced'
    error('ValidationException', api.put_parameter, Name='small', Value='x', Tier='Standard', Overwrite=True)
    error('ParameterLimitExceeded', api.put_parameter, Name='large', Value=large + 'x', Overwrite=True)
    assert api.get_parameter(Name='large')['Parameter']['Value'] == large
    versions = api.get_parameter_history(Name='small')['Parameters']
    assert [(p['Version'], p['Value']) for p in versions] == [(1, small), (2, small + 'x')]
    params = api.describe_parameters(ParameterFilters=[{'Key':'Tier', 'Values':['Advanced']}])['Parameters']
    assert {p['Name'] for p in params} == {'small', 'large'}
    assert api.put_parameter(Name='small', Value='x', Overwrite=True, Tier='Intelligent-Tiering')['Tier'] == 'Advanced'


def test_intelligent_tiering_standard_capacity_and_release(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    with sqlite3.connect(state) as db:
        db.executemany("INSERT INTO ssm_parameters VALUES('000000000000','us-east-1',?,?)",
                       ((f'fixture-{i}', '{"Tier":"Standard"}') for i in range(9999)))
    api.update_service_setting(SettingId=TIER, SettingValue='Intelligent-Tiering')
    assert api.put_parameter(Name='last', Type='String', Value='x')['Tier'] == 'Standard'
    error('ParameterLimitExceeded', api.put_parameter, Name='over', Type='String', Value='x', Tier='Standard')
    assert api.put_parameter(Name='over', Type='String', Value='x')['Tier'] == 'Advanced'
    assert api.put_parameter(Name='last', Value='x', Overwrite=True)['Tier'] == 'Standard'
    api.delete_parameter(Name='last')
    assert api.put_parameter(Name='reuse', Type='String', Value='x')['Tier'] == 'Standard'


def test_last_standard_slot_is_claimed_once(emulator):
    from concurrent.futures import ThreadPoolExecutor

    _, endpoint, state = emulator()
    api = client(endpoint)
    with sqlite3.connect(state) as db:
        db.executemany("INSERT INTO ssm_parameters VALUES('000000000000','us-east-1',?,?)",
                       ((f'fixture-{i}', '{"Tier":"Standard"}') for i in range(9999)))

    def write(i):
        return api.put_parameter(Name=f'concurrent-{i}', Type='String', Value='x',
                                 Tier='Intelligent-Tiering')['Tier']

    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sorted(pool.map(write, range(8))) == ['Advanced'] * 7 + ['Standard']
