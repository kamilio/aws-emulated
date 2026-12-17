"""Inventory persistence and custom schema lifecycle via the installed SSM SDK."""
import uuid

from test_launch_templates import error
from test_ssm import client

NODE = 'i-0123456789abcdef0'
OTHER = 'mi-1234567890abcdef0'
KIND = 'Custom:Workers'
STAMP = '2026-01-02T03:04:05Z'


def item(*names, kind=KIND, version='1.0', **kwargs):
    return dict(TypeName=kind, CaptureTime=STAMP, SchemaVersion=version,
                Content=[{'Name':name} for name in names], **kwargs)


def test_inventory_hash_atomicity_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    args = dict(InstanceId=NODE, TypeName=KIND)
    original = item('alpha','beta','gamma',ContentHash='first')
    api.put_inventory(InstanceId=NODE,Items=[original])
    first = api.list_inventory_entries(**args,MaxResults=1)
    assert first['Entries'] == [{'Name':'alpha'}]
    error('InvalidNextToken', api.list_inventory_entries, InstanceId=OTHER, TypeName=KIND, NextToken=first['NextToken'])
    process.terminate()
    process.wait(timeout=12)
    emulator()
    assert api.list_inventory_entries(**args,NextToken=first['NextToken'])['Entries']==original['Content'][1:]
    updated = dict(original,CaptureTime='2026-01-02T04:04:05Z')
    del updated['Content']
    api.put_inventory(InstanceId=NODE, Items=[updated])
    assert api.list_inventory_entries(**args)['CaptureTime']==updated['CaptureTime']
    error('ItemContentMismatchException',api.put_inventory,InstanceId=NODE,Items=[dict(updated,ContentHash='other')])
    bad = dict(item(kind='Custom:Invalid'),Content=[{'name':'a'},{'Name':'b'}])
    error('InvalidItemContentException',api.put_inventory,InstanceId=NODE,Items=[item('replacement'),bad])
    assert api.list_inventory_entries(**args)['Entries']==original['Content']
    assert api.get_inventory_schema()['Schemas']==[{'TypeName':KIND,'Version':'1.0','Attributes':[{'Name':'Name','DataType':'string'}]}]
    api.put_inventory(InstanceId=NODE, Items=[item('replacement',ContentHash='new')])
    assert api.list_inventory_entries(**args)['Entries']==[{'Name':'replacement'}]


def test_cross_type_filters_scope_and_pagination(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for node, values in [(NODE,['task-1','task-2','other']), (OTHER,['job'])]:
        api.put_inventory(InstanceId=node,Items=[item(*values),item(node,kind='AWS:InstanceInformation')])
    by_prefix = dict(Key=KIND+'.Name',Type='BeginWith',Values=['task-'])
    assert api.list_inventory_entries(InstanceId=NODE,TypeName=KIND,Filters=[by_prefix])['Entries']==item('task-1','task-2')['Content']
    matched = api.get_inventory(Filters=[by_prefix])['Entities']
    assert [entry['Id'] for entry in matched] == [NODE]
    assert matched[0]['Data']['AWS:InstanceInformation']['Content']==[{'Name':NODE}]
    result = dict(ResultAttributes=[{'TypeName':KIND}])
    first = api.get_inventory(**result, MaxResults=1)
    second = api.get_inventory(**result, NextToken=first['NextToken'])
    assert first['Entities'][0]['Id'] == NODE and second['Entities'][0]['Id'] == OTHER
    assert 'NextToken' not in second
    error('InvalidNextToken', api.get_inventory, NextToken=first['NextToken'])
    for other in [client(endpoint, account='111111111111'),client(endpoint,region='eu-west-1')]:
        assert other.get_inventory(**result)['Entities']==[]
        assert other.get_inventory_schema()['Schemas']==[]
    error('InvalidTypeNameException',api.put_inventory,InstanceId=NODE,Items=[item('test',kind='custom:bad')])
    error('InvalidInstanceId',api.put_inventory,InstanceId='unknown',Items=[item('test')])


def test_custom_schema_disable_reenable_and_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    for node,version in [(NODE,'1.2'),(OTHER,'1.10')]:
        api.put_inventory(InstanceId=node,Items=[item('old',version=version)])
    args = dict(TypeName=KIND,ClientToken=str(uuid.uuid4()),SchemaDeleteOption='DisableSchema')
    result = api.delete_inventory(**args)
    summary = result['DeletionSummary']
    assert (summary['TotalCount'],summary['RemainingCount'])==(2,0)
    assert {s['Version']:s['Count'] for s in summary['SummaryItems']}=={'1.2':1,'1.10':1}
    process.kill()
    process.wait(timeout=10)
    emulator()
    status = api.describe_inventory_deletions(DeletionId=result['DeletionId'])['InventoryDeletions'][0]
    assert status['LastStatus']=='Complete' and status['DeletionSummary']==summary
    assert api.list_inventory_entries(InstanceId=NODE,TypeName=KIND)['Entries']==[]
    error('UnsupportedInventorySchemaVersionException',api.put_inventory,InstanceId=NODE,Items=[item('old',version='1.9')])
    api.put_inventory(InstanceId=NODE,Items=[item('new',version='1.11')])
    assert api.delete_inventory(**args)['DeletionId']==result['DeletionId']
    assert api.list_inventory_entries(InstanceId=NODE,TypeName=KIND)['Entries']==[{'Name':'new'}]
    api.delete_inventory(TypeName=KIND)
    assert api.get_inventory_schema(TypeName=KIND)['Schemas']
    api.delete_inventory(TypeName=KIND,SchemaDeleteOption='DeleteSchema')
    assert api.get_inventory_schema(TypeName=KIND)['Schemas']==[]
    api.put_inventory(InstanceId=NODE,Items=[item('reset')])
    error('InvalidTypeNameException',api.delete_inventory,TypeName='AWS:InstanceInformation')
