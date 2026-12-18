"""AMP scraper lifecycle through the native boto3 service model."""
import os
import sqlite3

import boto3
from botocore.config import Config
import pytest

from test_aps import ACCOUNT, aps, body, client
from test_oam import error


CONFIG = {'configurationBlob': b'global:\n  scrape_interval: 30s\nscrape_configs: []\n'}
SOURCE = {'eksConfiguration': {'clusterArn': f'arn:aws:eks:us-east-1:{ACCOUNT}:cluster/app',
                               'subnetIds': ['subnet-123abc'], 'securityGroupIds': ['sg-123abc']}}
DESTINATION = {'ampConfiguration': {
    'workspaceArn': 'arn:aws:aps:us-east-1:222222222222:workspace/ws-external'}}
LOGGING = {'cloudWatchLogs': {
    'logGroupArn': f'arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws/prometheus/scraper:*'}}
COMPONENTS = [{'type': 'COLLECTOR', 'config': {'options': {'logLevel': 'DEBUG'}}},
              {'type': 'SERVICE_DISCOVERY'}, {'type': 'EXPORTER'}]


def test_scraper_lifecycle_tags_logging_and_restart(aps, emulator):
    _, api, _ = aps
    default = api.get_default_scraper_configuration()['configuration']
    assert isinstance(default, bytes) and b'scrape_configs:' in default
    created = api.create_scraper(alias='app', scrapeConfiguration=CONFIG, source=SOURCE,
                                 destination=DESTINATION, tags={'team': 'app'})
    sid, arn = created['scraperId'], created['arn']
    assert arn == f'arn:aws:aps:us-east-1:{ACCOUNT}:scraper/{sid}'
    assert created['ResponseMetadata']['HTTPStatusCode'] == 202
    assert created['status'] == {'statusCode': 'ACTIVE'}
    original = api.describe_scraper(scraperId=sid)['scraper']
    assert original['scrapeConfiguration'] == CONFIG
    assert original['source'] == SOURCE and original['destination'] == DESTINATION
    assert original['createdAt'] == original['lastModifiedAt']
    assert original['roleArn'].startswith(f'arn:aws:iam::{ACCOUNT}:role/')
    api.tag_resource(resourceArn=arn, tags={'team': 'ops', 'keep': 'yes'})
    api.untag_resource(resourceArn=arn, tagKeys=['team', 'absent'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'keep': 'yes'}
    changed_config = {'configurationBlob': b'# updated\r\n' + default}
    updated = api.update_scraper(scraperId=sid, alias='updated', scrapeConfiguration=changed_config)
    assert updated['ResponseMetadata']['HTTPStatusCode'] == 202
    assert updated['status'] == {'statusCode': 'ACTIVE'}
    changed = api.describe_scraper(scraperId=sid)['scraper']
    assert changed['alias'] == 'updated' and changed['scrapeConfiguration'] == changed_config
    assert changed['source'] == SOURCE and changed['destination'] == DESTINATION
    assert changed['createdAt'] == original['createdAt']
    assert changed['lastModifiedAt'] >= original['lastModifiedAt']
    assert changed['tags'] == {'keep': 'yes'}
    summary = api.list_scrapers()['scrapers'][0]
    assert summary == {key: value for key, value in changed.items() if key != 'scrapeConfiguration'}
    error('ResourceNotFoundException', api.describe_scraper_logging_configuration, scraperId=sid)
    logging = api.update_scraper_logging_configuration(scraperId=sid,
        loggingDestination=LOGGING, scraperComponents=COMPONENTS)
    assert logging['ResponseMetadata']['HTTPStatusCode'] == 202
    assert logging['status'] == {'statusCode': 'ACTIVE'}
    logged = body(api.describe_scraper_logging_configuration(scraperId=sid))
    assert logged['scraperId'] == sid and logged['loggingDestination'] == LOGGING
    assert logged['scraperComponents'] == COMPONENTS
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert api.describe_scraper(scraperId=sid)['scraper'] == changed
    assert body(api.describe_scraper_logging_configuration(scraperId=sid)) == logged
    assert api.get_default_scraper_configuration()['configuration'] == default
    assert api.delete_scraper_logging_configuration(scraperId=sid)['ResponseMetadata']['HTTPStatusCode'] == 202
    error('ResourceNotFoundException', api.describe_scraper_logging_configuration, scraperId=sid)
    error('ResourceNotFoundException', api.delete_scraper_logging_configuration, scraperId=sid)
    api.update_scraper_logging_configuration(scraperId=sid, loggingDestination=LOGGING,
                                              scraperComponents=COMPONENTS)
    deleted = api.delete_scraper(scraperId=sid)
    assert deleted['ResponseMetadata']['HTTPStatusCode'] == 202
    assert deleted['status'] == {'statusCode': 'DELETING'}
    error('ResourceNotFoundException', api.describe_scraper, scraperId=sid)
    error('ResourceNotFoundException', api.describe_scraper_logging_configuration, scraperId=sid)
    error('ResourceNotFoundException', api.list_tags_for_resource, resourceArn=arn)
    assert api.list_scrapers()['scrapers'] == []


def test_scraper_receipts_survive_changes_restart_and_deletion(aps, emulator):
    _, api, _ = aps
    request = dict(alias='original', scrapeConfiguration=CONFIG, source=SOURCE,
                   destination=DESTINATION, tags={'version': 'one'}, clientToken='create')
    created = api.create_scraper(**request)
    sid = created['scraperId']
    update = dict(scraperId=sid, alias='second', clientToken='update')
    updated = api.update_scraper(**update)
    api.update_scraper(scraperId=sid, alias='third')
    api.tag_resource(resourceArn=created['arn'], tags={'version': 'two'})
    current = api.describe_scraper(scraperId=sid)['scraper']
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert body(api.create_scraper(**request)) == body(created)
    assert body(api.update_scraper(**update)) == body(updated)
    assert api.describe_scraper(scraperId=sid)['scraper'] == current
    error('ConflictException', api.create_scraper, **(request | {'alias': 'different'}))
    error('ConflictException', api.update_scraper, **(update | {'alias': 'different'}))
    api.update_scraper_logging_configuration(scraperId=sid, loggingDestination=LOGGING,
                                              scraperComponents=COMPONENTS)
    log_deleted = api.delete_scraper_logging_configuration(scraperId=sid, clientToken='logging-delete')
    api.update_scraper_logging_configuration(scraperId=sid, loggingDestination=LOGGING,
                                              scraperComponents=COMPONENTS)
    assert body(api.delete_scraper_logging_configuration(scraperId=sid,
        clientToken='logging-delete')) == body(log_deleted)
    assert api.describe_scraper_logging_configuration(scraperId=sid)['scraperComponents'] == COMPONENTS
    deleted = api.delete_scraper(scraperId=sid, clientToken='delete')
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert body(api.delete_scraper(scraperId=sid, clientToken='delete')) == body(deleted)
    assert body(api.create_scraper(**request)) == body(created)
    assert body(api.update_scraper(**update)) == body(updated)
    assert body(api.delete_scraper_logging_configuration(scraperId=sid,
        clientToken='logging-delete')) == body(log_deleted)
    error('ResourceNotFoundException', api.describe_scraper, scraperId=sid)
    assert api.list_scrapers()['scrapers'] == []


@pytest.mark.parametrize('region,partition', [
    ('us-east-1', 'aws'), ('cn-north-1', 'aws-cn'), ('us-gov-west-1', 'aws-us-gov')])
def test_scraper_scope_and_partitions(aps, region, partition):
    _, base, _ = aps
    api = client(base.meta.endpoint_url, region=region)
    request = dict(scrapeConfiguration=CONFIG, source=SOURCE, destination=DESTINATION, clientToken='scope')
    created = api.create_scraper(**request)
    sid = created['scraperId']
    assert created['arn'] == f'arn:{partition}:aps:{region}:{ACCOUNT}:scraper/{sid}'
    for foreign in [client(base.meta.endpoint_url, account='222222222222', region=region),
                    client(base.meta.endpoint_url, region='eu-west-1')]:
        assert foreign.list_scrapers()['scrapers'] == []
        for method, params in [
            ('describe_scraper', {}), ('update_scraper', {'alias': 'foreign'}),
            ('delete_scraper', {}), ('describe_scraper_logging_configuration', {}),
            ('delete_scraper_logging_configuration', {}),
            ('update_scraper_logging_configuration', {'loggingDestination': LOGGING,
                                                       'scraperComponents': COMPONENTS}),
        ]:
            error('ResourceNotFoundException', getattr(foreign, method), scraperId=sid, **params)
        error('ValidationException', foreign.list_tags_for_resource, resourceArn=created['arn'])
        assert foreign.create_scraper(**request)['scraperId'] != sid


def test_scraper_pagination_filters_and_restart(aps, emulator):
    _, api, _ = aps
    created = [api.create_scraper(alias=alias, scrapeConfiguration=CONFIG,
                                  source=SOURCE, destination=DESTINATION)
               for alias in ['app', 'app-other', 'other', 'App']]
    assert [item['scraperId'] for item in api.list_scrapers(filters={'alias': ['app']})['scrapers']] == [created[0]['scraperId']]
    filters = {'alias': ['app', 'app-other'], 'status': ['ACTIVE'],
               'sourceArn': [SOURCE['eksConfiguration']['clusterArn']],
               'destinationArn': [DESTINATION['ampConfiguration']['workspaceArn']]}
    assert sorted(item['scraperId'] for item in api.list_scrapers(filters=filters)['scrapers']) == sorted(
        item['scraperId'] for item in created[:2])
    assert api.list_scrapers(filters={'status': ['DELETING']})['scrapers'] == []
    pages = list(api.get_paginator('list_scrapers').paginate(PaginationConfig={'PageSize': 2}))
    expected = sorted(item['scraperId'] for item in created)
    assert [item['scraperId'] for page in pages for item in page['scrapers']] == expected
    assert 'nextToken' not in pages[-1]
    token = pages[0]['nextToken']
    api.delete_scraper(scraperId=expected[1])
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert [item['scraperId'] for item in api.list_scrapers(nextToken=token)['scrapers']] == expected[2:]
    error('ValidationException', api.list_scrapers, nextToken=token, filters={'alias': ['app']})
    error('ValidationException', api.list_scrapers, nextToken='invalid')
    for foreign in [client(api.meta.endpoint_url, account='222222222222'),
                    client(api.meta.endpoint_url, region='eu-west-1')]:
        error('ValidationException', foreign.list_scrapers, nextToken=token)


def test_scraper_vpc_cloudwatch_exporters_and_roles(aps):
    _, api, _ = aps
    source = {'vpcConfiguration': {'subnetIds': ['subnet-123abc'], 'securityGroupIds': ['sg-123abc']}}
    destination = {'cloudWatchConfiguration': {'datasetArn': f'arn:aws:cloudwatch:us-east-1:{ACCOUNT}:dataset/app'}}
    roles = {'sourceRoleArn': f'arn:aws:iam::{ACCOUNT}:role/source',
             'targetRoleArn': 'arn:aws:iam::222222222222:role/target'}
    exporters = [{'openSearchConfiguration': {'domainArn': f'arn:aws:es:us-east-1:{ACCOUNT}:domain/app'}}]
    sid = api.create_scraper(scrapeConfiguration=CONFIG, source=source, destination=destination,
                            roleConfiguration=roles, exporters=exporters)['scraperId']
    original = api.describe_scraper(scraperId=sid)['scraper']
    assert original['source'] == source and original['destination'] == destination
    assert original['roleConfiguration'] == roles and original['exporters'] == exporters
    kafka = [{'kafkaConfiguration': {'clusterArn': f'arn:aws:kafka:us-east-1:{ACCOUNT}:cluster/app/id',
                                     'topicFilter': 'app.*', 'consumerGroupFilter': 'consumers.*'}}]
    api.update_scraper(scraperId=sid, destination=DESTINATION, exporters=kafka)
    changed = api.describe_scraper(scraperId=sid)['scraper']
    assert changed['exporters'] == kafka and changed['destination'] == DESTINATION
    assert changed['source'] == source and changed['roleConfiguration'] == roles
    api.update_scraper(scraperId=sid, exporters=[])
    assert api.describe_scraper(scraperId=sid)['scraper']['exporters'] == []


@pytest.mark.parametrize('change', [
    {'alias': 'bad alias'}, {'alias': '_bad'}, {'clientToken': 'with space'},
    {'scrapeConfiguration': {'configurationBlob': b'\x00\xff'}},
    {'scrapeConfiguration': {'configurationBlob': b'scrape_configs: ['}},
    {'scrapeConfiguration': {'configurationBlob': b'scrape_configs: [{}]'}},
    {'scrapeConfiguration': {'configurationBlob': b'scrape_configs: [{job_name: a}, {job_name: a}]'}},
    {'scrapeConfiguration': {}}, {'source': {}}, {'destination': {}},
    {'source': {'eksConfiguration': {'clusterArn': 'invalid', 'subnetIds': ['subnet-abc']}}},
    {'source': {'eksConfiguration': {'clusterArn': SOURCE['eksConfiguration']['clusterArn'], 'subnetIds': []}}},
    {'source': {'vpcConfiguration': {'subnetIds': ['subnet-abc'], 'securityGroupIds': ['invalid']}}},
    {'source': SOURCE | {'vpcConfiguration': {'subnetIds': ['subnet-abc'], 'securityGroupIds': ['sg-abc']}}},
    {'destination': {'ampConfiguration': {'workspaceArn': 'not-an-arn'}}},
    {'roleConfiguration': {'sourceRoleArn': 'not-an-arn'}},
    {'exporters': [{}]}, {'exporters': [{'openSearchConfiguration': {'domainArn': 'not-an-arn'}}]},
])
def test_scraper_validation_is_atomic(aps, change):
    _, base, _ = aps
    api = boto3.client('amp', endpoint_url=base.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id=ACCOUNT, aws_secret_access_key='test',
        config=Config(parameter_validation=False, retries={'max_attempts': 0}, connect_timeout=3, read_timeout=10))
    request = dict(alias='valid', scrapeConfiguration=CONFIG, source=SOURCE, destination=DESTINATION)
    error('ValidationException', api.create_scraper, **(request | change))
    assert api.list_scrapers()['scrapers'] == []
    sid = api.create_scraper(**request)['scraperId']
    original = api.describe_scraper(scraperId=sid)['scraper']
    if 'source' not in change:
        error('ValidationException', api.update_scraper, scraperId=sid, **change)
        assert api.describe_scraper(scraperId=sid)['scraper'] == original


@pytest.mark.parametrize('change', [
    {'loggingDestination': {}},
    {'loggingDestination': {'cloudWatchLogs': {'logGroupArn': 'invalid'}}},
    {'scraperComponents': []}, {'scraperComponents': [{'type': 'INVALID'}]},
])
def test_scraper_logging_validation_preserves_configuration(aps, change):
    _, base, _ = aps
    api = boto3.client('amp', endpoint_url=base.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id=ACCOUNT, aws_secret_access_key='test',
        config=Config(parameter_validation=False, retries={'max_attempts': 0}, connect_timeout=3, read_timeout=10))
    sid = api.create_scraper(scrapeConfiguration=CONFIG, source=SOURCE, destination=DESTINATION)['scraperId']
    request = dict(scraperId=sid, loggingDestination=LOGGING, scraperComponents=COMPONENTS)
    api.update_scraper_logging_configuration(**request)
    original = body(api.describe_scraper_logging_configuration(scraperId=sid))
    error('ValidationException', api.update_scraper_logging_configuration, **(request | change))
    assert body(api.describe_scraper_logging_configuration(scraperId=sid)) == original


def test_scraper_receipt_failure_rolls_back_creation(aps):
    _, api, database = aps
    request = dict(scrapeConfiguration=CONFIG, source=SOURCE, destination=DESTINATION, clientToken='retry')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON aps_receipts "
                   "BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalServerException', api.create_scraper, **request)
    assert api.list_scrapers()['scrapers'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_receipt')
    created = api.create_scraper(**request)
    assert api.create_scraper(**request)['scraperId'] == created['scraperId']
    assert len(api.list_scrapers()['scrapers']) == 1
