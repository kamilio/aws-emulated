"""OAM ownership, sink policies, atomic resource changes and AWS REST interoperability."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import subprocess
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest
import requests

from test_logs_cli import cli

METRIC = 'AWS::CloudWatch::Metric'
LOGS = 'AWS::Logs::LogGroup'
MONITOR = '111111111111'
SOURCE = '222222222222'


def client(endpoint, account=MONITOR, region='us-east-1'):
    return boto3.client('oam', endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key='test', region_name=region,
        config=Config(retries={'max_attempts': 0}, connect_timeout=3, read_timeout=15))


@pytest.fixture
def oam(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_OAM_BINARY'))
    return process, client(endpoint), client(endpoint, SOURCE), database


def policy(api, sink, statements=None):
    if statements is None:
        statements = [{'Effect': 'Allow', 'Principal': {'AWS': f'arn:aws:iam::{SOURCE}:root'},
            'Action': ['oam:CreateLink', 'oam:UpdateLink'], 'Resource': sink,
            'Condition': {'ForAllValues:StringEquals': {'oam:ResourceTypes': [METRIC, LOGS]}}}]
    raw = json.dumps({'Version': '2012-10-17', 'Statement': statements}, indent=2)
    assert api.put_sink_policy(SinkIdentifier=sink, Policy=raw)['Policy'] == raw
    assert api.get_sink_policy(SinkIdentifier=sink)['Policy'] == raw
    return raw


def link(api, sink, **change):
    return api.create_link(**({'SinkIdentifier': sink, 'LabelTemplate': '$AccountName/$AccountEmailNoDomain', 'ResourceTypes': [METRIC]} | change))


def error(code, call, **kwargs):
    with pytest.raises(ClientError) as result: call(**kwargs)
    assert result.value.response['Error']['Code'] == code, result.value
    assert result.value.response['Error']['Message']
    return result.value.response


def test_cross_account_lifecycle_filters_tags_restart_and_deletion_guards(oam, emulator):
    process, monitor, source, _ = oam
    sink = monitor.create_sink(Name='central-observability', Tags={'environment': 'dev'})
    arn = sink['Arn']
    assert arn.startswith('arn:aws:oam:us-east-1:111111111111:sink/')
    assert monitor.get_sink(Identifier=arn)['Id'] == sink['Id']
    assert 'Policy' not in monitor.get_sink_policy(SinkIdentifier=arn)
    error('InvalidParameterException', link, api=source, sink=arn)
    raw = policy(monitor, arn)
    created = link(source, arn, Tags={'雪 /+': 'hello', 'remove': 'yes'}, LinkConfiguration={'MetricConfiguration': {'Filter': "Namespace LIKE 'AWS/%'"}})
    lid = created['Arn']
    assert created['Label'] == SOURCE + '/' + SOURCE
    assert created['Tags']['雪 /+'] == 'hello'
    assert 'Tags' not in source.get_link(Identifier=lid, IncludeTags=False)
    assert 'Tags' not in monitor.get_sink(Identifier=arn, IncludeTags=False)
    assert 'Policy' not in monitor.get_sink(Identifier=arn)
    error('ConflictException', monitor.delete_sink, Identifier=arn)
    error('ConflictException', link, api=source, sink=arn)
    source.tag_resource(ResourceArn=lid, Tags={'雪 /+': 'changed', 'new': 'tag'})
    source.untag_resource(ResourceArn=lid, TagKeys=['remove', 'absent'])
    assert source.list_tags_for_resource(ResourceArn=lid)['Tags'] == {'雪 /+': 'changed', 'new': 'tag'}
    changed = source.update_link(Identifier=lid, ResourceTypes=[METRIC, LOGS], IncludeTags=False,
        LinkConfiguration={'MetricConfiguration': {'Filter': '*'}, 'LogGroupConfiguration': {'Filter': "LogGroupName LIKE '/aws/%'"}})
    assert changed['LinkConfiguration'] == {'LogGroupConfiguration': {'Filter': "LogGroupName LIKE '/aws/%'"}}
    assert 'Tags' not in changed and changed['Id'] == created['Id']
    assert monitor.list_attached_links(SinkIdentifier=arn)['Items'] == [{'Label': created['Label'], 'LinkArn': lid, 'ResourceTypes': [METRIC, LOGS]}]
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_OAM_BINARY'))
    assert monitor.get_sink_policy(SinkIdentifier=arn)['Policy'] == raw
    assert source.get_link(Identifier=lid)['LinkConfiguration'] == changed['LinkConfiguration']
    changed = source.update_link(Identifier=lid, ResourceTypes=[METRIC])
    assert 'LinkConfiguration' not in changed and changed['Tags'] == {'雪 /+': 'changed', 'new': 'tag'}
    source.delete_link(Identifier=lid)
    assert source.list_links()['Items'] == monitor.list_attached_links(SinkIdentifier=arn)['Items'] == []
    monitor.delete_sink(Identifier=arn)
    error('ResourceNotFoundException', monitor.get_sink, Identifier=arn)
    error('ResourceNotFoundException', source.get_link, Identifier=lid)


@pytest.mark.parametrize('region,partition', [('us-east-1','aws'), ('cn-north-1','aws-cn'), ('us-gov-west-1','aws-us-gov')])
def test_ownership_region_partition_and_single_sink_quota(oam, region, partition):
    _, default, _, _ = oam
    endpoint = default.meta.endpoint_url
    monitor = client(endpoint, region=region); source = client(endpoint, SOURCE, region)
    arn = monitor.create_sink(Name='same-name')['Arn']
    assert arn.startswith(f'arn:{partition}:oam:{region}:{MONITOR}:sink/')
    error('ConflictException', monitor.create_sink, Name='another')
    policy(monitor, arn, [{'Effect': 'Allow', 'Principal': {'AWS': [SOURCE, f'arn:{partition}:iam::{SOURCE}:root']}, 'Action': 'oam:*', 'Resource': '*'}])
    lid = link(source, arn)['Arn']
    for foreign in [source, client(endpoint, MONITOR, 'eu-west-1')]:
        for call, key in [(foreign.get_sink,'Identifier'),(foreign.get_sink_policy,'SinkIdentifier'),(foreign.delete_sink,'Identifier'),(foreign.list_attached_links,'SinkIdentifier'),(foreign.list_tags_for_resource,'ResourceArn')]:
            error('ResourceNotFoundException', call, **{key: arn})
        assert foreign.list_sinks()['Items'] == []
    for foreign in [monitor, client(endpoint, SOURCE, 'eu-west-1')]:
        error('ResourceNotFoundException', foreign.get_link, Identifier=lid)
        error('ResourceNotFoundException', foreign.delete_link, Identifier=lid)
        error('ResourceNotFoundException', foreign.tag_resource, ResourceArn=lid, Tags={'bad': 'write'})
        assert foreign.list_links()['Items'] == []
    error('ResourceNotFoundException', link, api=client(endpoint,SOURCE,'eu-west-1'), sink=arn)
    assert source.get_link(Identifier=lid)['SinkArn'] == arn


@pytest.mark.parametrize('statement', [
    {'Principal': {'AWS': '333333333333'}},
    {'Action': 'oam:UpdateLink'},
    {'Resource': 'arn:aws:oam:us-east-1:111111111111:sink/00000000-0000-0000-0000-000000000000'},
    {'Condition': {'StringEquals': {'aws:PrincipalOrgID': 'o-example'}}},
    {'Condition': {'ForAllValues:StringEquals': {'oam:ResourceTypes': [LOGS]}}},
    {'Condition': {'UnsupportedOperator': {'oam:ResourceTypes': [METRIC]}}},
])
def test_sink_policy_refusals_never_create_links(oam, statement):
    _, monitor, source, _ = oam
    arn = monitor.create_sink(Name='policy-test')['Arn']
    policy(monitor, arn, [{'Effect': 'Allow', 'Principal': '*', 'Action': ['oam:CreateLink','oam:UpdateLink'], 'Resource': '*'} | statement])
    error('InvalidParameterException', link, api=source, sink=arn)
    assert source.list_links()['Items'] == monitor.list_attached_links(SinkIdentifier=arn)['Items'] == []
    monitor.delete_sink(Identifier=arn)


def test_explicit_deny_policy_changes_and_failed_updates_preserve_link(oam):
    _, monitor, source, _ = oam
    arn = monitor.create_sink(Name='policy-test')['Arn']
    allow = {'Effect': 'Allow', 'Principal': '*', 'Action': 'oam:*', 'Resource': '*'}
    deny = {'Effect': 'Deny', 'Principal': {'AWS': SOURCE}, 'Action': 'oam:CreateLink', 'Resource': '*'}
    policy(monitor, arn, [deny, allow])
    error('InvalidParameterException', link, api=source, sink=arn)
    policy(monitor, arn, [allow, deny])
    error('InvalidParameterException', link, api=source, sink=arn)
    policy(monitor, arn, [allow])
    created = link(source, arn, LinkConfiguration={'MetricConfiguration': {'Filter': "Namespace='App'"}})
    deny['Action'] = 'oam:UpdateLink'; policy(monitor, arn, [allow, deny])
    error('InvalidParameterException', source.update_link, Identifier=created['Arn'], ResourceTypes=[LOGS])
    assert source.get_link(Identifier=created['Arn'])['ResourceTypes'] == [METRIC]
    assert source.get_link(Identifier=created['Arn'])['LinkConfiguration'] == created['LinkConfiguration']
    # Revoking creation/update permission must not prevent the source from removing its link.
    source.delete_link(Identifier=created['Arn']); monitor.delete_sink(Identifier=arn)


def test_link_quota_keyset_pagination_restart_and_token_scope(oam, emulator):
    process, monitor, source, _ = oam
    links=[]; sinks=[]
    for index in range(6):
        owner=client(monitor.meta.endpoint_url, str(100000000000+index))
        arn=owner.create_sink(Name='central')['Arn']; policy(owner,arn)
        sinks.append((owner,arn))
        if index<5: links.append(link(source,arn)['Arn'])
        else: error('ServiceQuotaExceededException', link, api=source, sink=arn)
    page=source.list_links(MaxResults=2); token=page['NextToken']
    expected=sorted(links); assert [v['Arn'] for v in page['Items']]==expected[:2]
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_OAM_BINARY'))
    source.delete_link(Identifier=expected[0])
    remaining=source.list_links(MaxResults=2,NextToken=token)
    assert [v['Arn'] for v in remaining['Items']]==expected[2:4]
    assert [v['Arn'] for v in source.list_links(NextToken=remaining['NextToken'])['Items']]==expected[4:]
    for api in [monitor,client(monitor.meta.endpoint_url,SOURCE,'eu-west-1')]:
        error('InvalidParameterException',api.list_links,NextToken=token)
    error('InvalidParameterException',source.list_sinks,NextToken=token)
    link(source,sinks[-1][1])
    for owner,arn in sinks:
        for value in owner.list_attached_links(SinkIdentifier=arn)['Items']: source.delete_link(Identifier=value['LinkArn'])
        owner.delete_sink(Identifier=arn)


def test_attached_links_pagination_and_concurrent_sink_deletion(oam):
    _, monitor, _, _=oam
    arn=monitor.create_sink(Name='central')['Arn']
    policy(monitor,arn,[{'Effect':'Allow','Principal':'*','Action':'oam:*','Resource':'*'}])
    clients=[client(monitor.meta.endpoint_url,str(200000000000+i)) for i in range(7)]
    expected=sorted(link(api,arn)['Arn'] for api in clients)
    pages=list(monitor.get_paginator('list_attached_links').paginate(SinkIdentifier=arn,PaginationConfig={'PageSize':2}))
    assert [v['LinkArn'] for page in pages for v in page['Items']]==expected
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures=[pool.submit(api.delete_link,Identifier=api.list_links()['Items'][0]['Arn']) for api in clients]
        for future in futures:future.result()
    source=client(monitor.meta.endpoint_url,SOURCE)
    with ThreadPoolExecutor(max_workers=2) as pool:
        created=pool.submit(link,source,arn);deleted=pool.submit(monitor.delete_sink,Identifier=arn)
        try:
            resource=created.result()
        except ClientError as caught:
            assert caught.response['Error']['Code']=='ResourceNotFoundException';deleted.result()
        else:
            with pytest.raises(ClientError) as caught:deleted.result()
            assert caught.value.response['Error']['Code']=='ConflictException'
            source.delete_link(Identifier=resource['Arn']);monitor.delete_sink(Identifier=arn)


def test_failed_writes_and_concurrent_creation_are_atomic(oam):
    _, monitor, source, database=oam
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures=[pool.submit(monitor.create_sink,Name=f'sink-{i}') for i in range(4)]
        successful=[]
        for future in futures:
            try:successful.append(future.result())
            except ClientError as caught: assert caught.response['Error']['Code']=='ConflictException'
    assert len(successful)==1;arn=successful[0]['Arn'];original=policy(monitor,arn)
    for table,call in [('oam_sinks',lambda:monitor.tag_resource(ResourceArn=arn,Tags={'fail':'write'})),('oam_sinks',lambda:monitor.put_sink_policy(SinkIdentifier=arn,Policy='{"Statement":[]}')),('oam_links',lambda:link(source,arn))]:
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_write BEFORE {'INSERT' if table=='oam_links' else 'UPDATE'} ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalServiceFault',call)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_write')
        assert monitor.list_tags_for_resource(ResourceArn=arn)['Tags']=={}
        assert monitor.get_sink_policy(SinkIdentifier=arn)['Policy']==original
        assert source.list_links()['Items']==[]
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures=[pool.submit(link,source,arn) for _ in range(4)];successful=[]
        for future in futures:
            try:successful.append(future.result())
            except ClientError as caught:assert caught.response['Error']['Code']=='ConflictException'
    assert len(successful)==1


def test_aws_cli_tags_validation_and_no_partial_tag_updates(oam):
    _, monitor, _, _=oam;endpoint=monitor.meta.endpoint_url
    sink=json.loads(cli(endpoint,'oam','create-sink','--name','cli-sink','--tags','{"hello":"world"}'))
    arn=sink['Arn'];cli(endpoint,'oam','tag-resource','--resource-arn',arn,'--tags','{"space /+雪":"value"}')
    assert json.loads(cli(endpoint,'oam','list-tags-for-resource','--resource-arn',arn))['Tags']=={'hello':'world','space /+雪':'value'}
    cli(endpoint,'oam','untag-resource','--resource-arn',arn,'--tag-keys','space /+雪')
    assert json.loads(cli(endpoint,'oam','get-sink','--identifier',arn))['Tags']=={'hello':'world'}
    api=client(endpoint,'000000000000')
    api.tag_resource(ResourceArn=arn,Tags={str(i):'value' for i in range(49)})
    error('TooManyTagsException',api.tag_resource,ResourceArn=arn,Tags={'overflow':'bad'})
    assert len(api.list_tags_for_resource(ResourceArn=arn)['Tags'])==50
    error('InvalidParameterException',api.put_sink_policy,SinkIdentifier=arn,Policy='not JSON')
    assert 'Policy' not in api.get_sink_policy(SinkIdentifier=arn)
    cli(endpoint,'oam','delete-sink','--identifier',arn)


@pytest.mark.parametrize('action,body,code', [
    ('CreateSink',{},'MissingRequiredParameterException'),('CreateSink',{'Name':'bad name'},'InvalidParameterException'),
    ('CreateSink',{'Name':[]},'InvalidParameterException'),('CreateSink',{'Name':'name','Tags':{'key':7}},'InvalidParameterException'),
    ('CreateLink',{'LabelTemplate':'label','ResourceTypes':['invalid'],'SinkIdentifier':'missing'},'InvalidParameterException'),
    ('ListLinks',{'MaxResults':6},'InvalidParameterException'),('ListSinks',{'NextToken':'garbage'},'InvalidParameterException'),
    ('CreateSink',[], 'InvalidParameterException'),
])
def test_rest_validation(oam,action,body,code):
    _,monitor,_,_=oam
    response=requests.post(monitor.meta.endpoint_url+'/'+action,json=body,headers={'Authorization':f'AWS4-HMAC-SHA256 Credential={MONITOR}/20261204/us-east-1/oam/aws4_request'})
    assert response.status_code==400 and response.json()['__type']==code
    assert response.headers['x-amzn-errortype']==code and response.headers['x-amzn-requestid']
    assert monitor.list_sinks()['Items']==[]


def test_mixed_s3_tag_paths_and_module_removal_preserve_oam(emulator):
    mixed = os.environ.get('AWS_MOCK_OAM_MIXED_BINARY')
    s3_only = os.environ.get('AWS_MOCK_S3_BINARY')
    if not mixed or not s3_only:
        pytest.skip('Set AWS_MOCK_OAM_MIXED_BINARY (cli,oam,s3) and AWS_MOCK_S3_BINARY (cli,s3)')
    process, endpoint, _ = emulator(executable=mixed)
    monitor = client(endpoint); source = client(endpoint, SOURCE)
    arn = monitor.create_sink(Name='preserved', Tags={'owner':'monitor'})['Arn']
    policy(monitor, arn); created = link(source, arn)
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id=MONITOR,
        aws_secret_access_key='test', region_name='us-east-1',
        config=Config(s3={'addressing_style':'path'}, signature_version='s3v4', retries={'max_attempts':0}))
    s3.create_bucket(Bucket='tags')
    # Both services use /tags/{arn}; only the signing service distinguishes them.
    s3.put_object(Bucket='tags', Key=arn, Body=b'object, not OAM tags')
    assert s3.get_object(Bucket='tags', Key=arn)['Body'].read() == b'object, not OAM tags'
    assert monitor.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'owner':'monitor'}
    monitor.tag_resource(ResourceArn=arn, Tags={'updated':'yes'})
    process.terminate(); assert process.wait(timeout=15) == 0
    process, _, _ = emulator(executable=s3_only)
    assert s3.get_object(Bucket='tags', Key=arn)['Body'].read() == b'object, not OAM tags'
    s3.put_object(Bucket='tags', Key=arn, Body=b'S3 survived')
    process.terminate(); assert process.wait(timeout=15) == 0
    emulator(executable=mixed)
    assert monitor.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'owner':'monitor','updated':'yes'}
    assert source.get_link(Identifier=created['Arn'])['SinkArn'] == arn
    assert monitor.list_attached_links(SinkIdentifier=arn)['Items'][0]['LinkArn'] == created['Arn']
    assert s3.get_object(Bucket='tags', Key=arn)['Body'].read() == b'S3 survived'
    s3.delete_object(Bucket='tags', Key=arn)
    assert monitor.list_tags_for_resource(ResourceArn=arn)['Tags']['updated'] == 'yes'
    source.delete_link(Identifier=created['Arn']); monitor.delete_sink(Identifier=arn)
    s3.delete_bucket(Bucket='tags')


def test_standalone_stack_discovers_only_oam_and_reuses_endpoint(tmp_path, monkeypatch):
    binary = os.environ.get('AWS_MOCK_OAM_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_OAM_BINARY to cli,oam')
    monkeypatch.setenv('DOCKER_HOST', 'unix:///nonexistent-oam-docker.sock')
    published = tmp_path/'endpoints.json'
    endpoint = None; sink = None
    for restart in [False, True]:
        with (tmp_path/'launcher.log').open('a') as output:
            process = subprocess.Popen([binary,'stack','--data-dir',str(tmp_path),'--service','oam='+binary],stdout=output,stderr=output)
        try:
            deadline = time.monotonic()+15
            while True:
                assert process.poll() is None, (tmp_path/'launcher.log').read_text()
                document = json.loads(published.read_text()) if published.exists() else {}
                if document.get('pid') == process.pid: break
                assert time.monotonic()<deadline, (tmp_path/'launcher.log').read_text()
                time.sleep(.05)
            assert set(document['services']) == {'oam'}
            discovered = document['services']['oam']
            if restart: assert discovered == endpoint
            endpoint = discovered
            assert requests.get(endpoint+'/health',timeout=3).json()['services'] == {'oam':'running'}
            monitor = client(endpoint)
            if not restart: sink = monitor.create_sink(Name='standalone')['Arn']
            assert monitor.get_sink(Identifier=sink)['Name'] == 'standalone'
            with sqlite3.connect(tmp_path/'oam'/'state.sqlite') as db:
                assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('s3_buckets','logs_groups','cloudwatch_metrics')").fetchall()
            if restart: monitor.delete_sink(Identifier=sink)
        finally:
            process.terminate()
            try: assert process.wait(timeout=20) == 0
            except subprocess.TimeoutExpired:
                process.kill(); process.wait(timeout=5)
                raise
        assert not published.exists()


def test_same_account_links_require_policy_and_preserve_all_resource_types(oam):
    _, monitor, _, _ = oam
    arn = monitor.create_sink(Name='same-account')['Arn']
    resource_types = [METRIC, LOGS, 'AWS::XRay::Trace', 'AWS::ApplicationInsights::Application',
        'AWS::InternetMonitor::Monitor', 'AWS::ApplicationSignals::Service',
        'AWS::ApplicationSignals::ServiceLevelObjective']
    error('InvalidParameterException', link, api=monitor, sink=arn, ResourceTypes=resource_types)
    policy(monitor, arn, [{'Effect':'Allow','Principal':{'AWS':MONITOR},'Action':'oam:*','Resource':arn,
        'Condition':{'ForAllValues:StringLike':{'oam:ResourceTypes':'AWS::*'}}}])
    created = link(monitor, arn, ResourceTypes=resource_types)
    assert created['ResourceTypes'] == resource_types
    assert monitor.get_link(Identifier=created['Arn'])['ResourceTypes'] == resource_types
    policy(monitor, arn, [{'Effect':'Deny','Principal':'*','Action':'oam:UpdateLink','Resource':'*',
        'Condition':{'ForAnyValue:StringEquals':{'oam:ResourceTypes':LOGS}}},
        {'Effect':'Allow','Principal':'*','Action':'oam:UpdateLink','Resource':'*'}])
    error('InvalidParameterException', monitor.update_link, Identifier=created['Arn'], ResourceTypes=[METRIC,LOGS])
    assert monitor.update_link(Identifier=created['Arn'],ResourceTypes=[METRIC])['ResourceTypes'] == [METRIC]
    monitor.delete_link(Identifier=created['Arn']); monitor.delete_sink(Identifier=arn)
