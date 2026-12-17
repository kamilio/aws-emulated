"""AMP Alertmanager definition SDK lifecycle and configuration validation."""
import os
import sqlite3

import pytest

from test_aps import aps, client
from test_oam import error


DEFINITION = b'''alertmanager_config: |
  route:
    receiver: default
    group_wait: 30s
    routes:
      - receiver: secondary
        matchers: ['severity="critical"']
  receivers:
    - name: default
    - name: secondary
template_files:
  message.tmpl: '{{ define "message" }}Local template{{ end }}'
'''


def test_definition_lifecycle_restart_and_cascade(aps, emulator):
    process, api, database = aps
    wid = api.create_workspace()['workspaceId']
    error('ResourceNotFoundException', api.describe_alert_manager_definition, workspaceId=wid)
    error('ResourceNotFoundException', api.put_alert_manager_definition, workspaceId=wid, data=DEFINITION)
    created = api.create_alert_manager_definition(workspaceId=wid, data=DEFINITION)
    assert created['ResponseMetadata']['HTTPStatusCode'] == 202
    assert created['status'] == {'statusCode': 'ACTIVE'}
    original = api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']
    assert original['data'] == DEFINITION
    assert original['createdAt'] == original['modifiedAt']
    error('ConflictException', api.create_alert_manager_definition, workspaceId=wid, data=DEFINITION)
    updated = DEFINITION.replace(b'30s', b'1m')
    assert api.put_alert_manager_definition(workspaceId=wid, data=updated)['status']['statusCode'] == 'ACTIVE'
    changed = api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']
    assert changed['data'] == updated and changed['createdAt'] == original['createdAt']
    assert changed['modifiedAt'] >= original['modifiedAt']
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition'] == changed
    assert api.delete_alert_manager_definition(workspaceId=wid)['ResponseMetadata']['HTTPStatusCode'] == 202
    error('ResourceNotFoundException', api.describe_alert_manager_definition, workspaceId=wid)
    error('ResourceNotFoundException', api.delete_alert_manager_definition, workspaceId=wid)
    api.create_alert_manager_definition(workspaceId=wid, data=DEFINITION)
    api.delete_workspace(workspaceId=wid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM aps_alertmanager').fetchone()[0] == 0


@pytest.mark.parametrize('bad', [
    b'\xff', b'key: [', b'alertmanager_config: |\n  route: [',
    b'alertmanager_config: {}', b'alertmanager_config: |\n  receivers: []',
    DEFINITION.replace(b'receiver: default', b'receiver: missing'),
    DEFINITION.replace(b'name: secondary', b'name: default'),
    DEFINITION.replace(b'30s', b'30nonsense'),
    DEFINITION.replace(b'  message.tmpl:', b'  message.tmpl: [\n  broken:'),
    b'x' * (1024 * 1024 + 1),
])
def test_invalid_yaml_does_not_create_or_replace_definition(aps, bad):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    error('ValidationException', api.create_alert_manager_definition, workspaceId=wid, data=bad)
    error('ResourceNotFoundException', api.describe_alert_manager_definition, workspaceId=wid)
    api.create_alert_manager_definition(workspaceId=wid, data=DEFINITION)
    original = api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']
    error('ValidationException', api.put_alert_manager_definition, workspaceId=wid, data=bad)
    assert api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition'] == original


def test_scope_and_atomic_failed_update(aps):
    _, api, database = aps
    wid = api.create_workspace()['workspaceId']
    api.create_alert_manager_definition(workspaceId=wid, data=DEFINITION)
    for other in [client(api.meta.endpoint_url, account='222222222222'),
                  client(api.meta.endpoint_url, region='eu-west-1')]:
        for method in ['describe_alert_manager_definition', 'delete_alert_manager_definition',
                       'create_alert_manager_definition', 'put_alert_manager_definition']:
            args = {'workspaceId': wid}
            if method.startswith(('create', 'put')):
                args['data'] = DEFINITION
            error('ResourceNotFoundException', getattr(other, method), **args)
    second = api.create_workspace()['workspaceId']
    error('ResourceNotFoundException', api.describe_alert_manager_definition, workspaceId=second)
    original = api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_alertmanager BEFORE UPDATE ON aps_alertmanager BEGIN SELECT RAISE(ABORT,'injected'); END")
    error('InternalServerException', api.put_alert_manager_definition, workspaceId=wid, data=DEFINITION.replace(b'30s', b'2m'))
    assert api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition'] == original


def test_alertmanager_receipts_do_not_replay_stale_updates_or_deletes(aps, emulator):
    _, api, _ = aps
    wid = api.create_workspace(clientToken='same')['workspaceId']
    request = dict(workspaceId=wid, clientToken='same')
    changed = DEFINITION.replace(b'30s', b'60s')
    api.create_alert_manager_definition(**request, data=DEFINITION)
    api.create_alert_manager_definition(**request, data=DEFINITION)
    error('ConflictException', api.create_alert_manager_definition, **request, data=changed)
    api.put_alert_manager_definition(**request, data=changed)
    api.put_alert_manager_definition(workspaceId=wid, data=DEFINITION)
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    api.put_alert_manager_definition(**request, data=changed)
    assert api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']['data'] == DEFINITION
    api.delete_alert_manager_definition(**request)
    api.create_alert_manager_definition(workspaceId=wid, data=changed)
    api.delete_alert_manager_definition(**request)
    assert api.describe_alert_manager_definition(workspaceId=wid)['alertManagerDefinition']['data'] == changed
