"""Reservation prices are simulated metadata; these tests never launch databases or purchase AWS capacity."""
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_mysql import mysql


@pytest.fixture
def reserved(emulator, postgres, mysql):
    process,endpoint,database=emulator('--postgres-bin',str(postgres),'--mysql-server',mysql[0],'--mysql-client',mysql[1])
    return process,endpoint,database,client(endpoint)


def offers(api, **kwargs):
    return api.describe_reserved_db_instances_offerings(**kwargs)['ReservedDBInstancesOfferings']


@pytest.mark.parametrize('product',['postgresql','mysql','aurora-postgresql','aurora-mysql'])
def test_native_catalog_filter_prices_and_purchase_roundtrip(reserved, product):
    _,endpoint,_,api=reserved
    # ProductDescription is a substring filter for offerings, exact for purchased reservations.
    choices=offers(api,ProductDescription=product,Duration='1',OfferingType='Partial Upfront',MultiAZ=False)
    chosen=next(o for o in choices if o['ProductDescription']==product)
    assert chosen['Duration']==31536000 and chosen['CurrencyCode']=='USD'
    assert chosen['FixedPrice']==20.0 and chosen['UsagePrice']==0.0
    assert chosen['RecurringCharges']==[{'RecurringChargeAmount':0.005,'RecurringChargeFrequency':'Hourly'}]
    assert offers(api,ReservedDBInstancesOfferingId=chosen['ReservedDBInstancesOfferingId'])==[chosen]
    assert chosen in offers(api,ProductDescription=product,Duration='31536000',DBInstanceClass=chosen['DBInstanceClass'],OfferingType='Partial Upfront',MultiAZ=False)
    reservation=api.purchase_reserved_db_instances_offering(ReservedDBInstancesOfferingId=chosen['ReservedDBInstancesOfferingId'],
        ReservedDBInstanceId='my-reservation',DBInstanceCount=2,Tags=[{'Key':'purpose','Value':'local-only'}])['ReservedDBInstance']
    for field,value in chosen.items():assert reservation[field]==value
    assert reservation['State']=='active' and reservation['DBInstanceCount']==2
    assert reservation['ReservedDBInstanceArn'].endswith(':ri:my-reservation')
    assert reservation['LeaseId']
    arn=reservation['ReservedDBInstanceArn']
    assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[{'Key':'purpose','Value':'local-only'}]
    api.add_tags_to_resource(ResourceName=arn,Tags=[{'Key':'owner','Value':'development'}])
    api.remove_tags_from_resource(ResourceName=arn,TagKeys=['purpose'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[{'Key':'owner','Value':'development'}]
    for query in [dict(ReservedDBInstanceId='my-reservation'),dict(LeaseId=reservation['LeaseId']),
            dict(ReservedDBInstancesOfferingId=chosen['ReservedDBInstancesOfferingId']),dict(ProductDescription=product)]:
        assert api.describe_reserved_db_instances(**query)['ReservedDBInstances']==[reservation]
    assert not api.describe_db_instances()['DBInstances']
    assert not client(endpoint,region='eu-west-1').describe_reserved_db_instances()['ReservedDBInstances']
    assert not client(endpoint,account='111111111111').describe_reserved_db_instances()['ReservedDBInstances']


def test_catalog_pagination_scope_terms_and_errors(reserved):
    _,endpoint,_,api=reserved
    pages=list(api.get_paginator('describe_reserved_db_instances_offerings').paginate(PaginationConfig={'PageSize':20}))
    all_offers=[o for p in pages for o in p['ReservedDBInstancesOfferings']]
    assert len(all_offers)>100
    assert len({o['ReservedDBInstancesOfferingId'] for o in all_offers})==len(all_offers)
    assert {o['Duration'] for o in all_offers}=={31536000,94608000}
    assert {o['OfferingType'] for o in all_offers}=={'No Upfront','Partial Upfront','All Upfront'}
    assert all(o['DBInstanceClass']!='db.serverless' for o in all_offers)
    assert all(not o['MultiAZ'] for o in all_offers if o['ProductDescription'].startswith('aurora-'))
    assert not offers(api,DBInstanceClass='db.serverless')
    assert not offers(api,ProductDescription='oracle')
    marker=pages[0]['Marker']
    error('InvalidParameterValue',api.describe_reserved_db_instances_offerings,Marker=marker,OfferingType='No Upfront')
    error('InvalidParameterValue',client(endpoint,region='eu-west-1').describe_reserved_db_instances_offerings,Marker=marker)
    for kwargs in [dict(Duration='2'),dict(OfferingType='unknown'),dict(MaxRecords=19),dict(Marker='bad'),dict(Filters=[{'Name':'engine','Values':['mysql']}])]:
        error('InvalidParameterValue',api.describe_reserved_db_instances_offerings,**kwargs)
    error('ReservedDBInstancesOfferingNotFound',api.describe_reserved_db_instances_offerings,ReservedDBInstancesOfferingId='missing')
    error('ReservedDBInstancesOfferingNotFound',api.purchase_reserved_db_instances_offering,ReservedDBInstancesOfferingId='missing')
    error('ReservedDBInstanceNotFound',api.describe_reserved_db_instances,ReservedDBInstanceId='missing')
    selected=all_offers[0]['ReservedDBInstancesOfferingId']
    error('ReservedDBInstancesOfferingNotFound',client(endpoint,region='eu-west-1').purchase_reserved_db_instances_offering,ReservedDBInstancesOfferingId=selected)
    for count in [0,-1,2147483648]:
        error('InvalidParameterValue',api.purchase_reserved_db_instances_offering,ReservedDBInstancesOfferingId=selected,DBInstanceCount=count)
    assert not api.describe_reserved_db_instances()['ReservedDBInstances']


def test_reservation_restart_retirement_pagination_and_atomic_admission(reserved,emulator):
    process,endpoint,database,api=reserved
    offering=offers(api,ProductDescription='postgresql',OfferingType='All Upfront',Duration='3')[0]
    assert offering['FixedPrice']==150.0 or offering['FixedPrice']==300.0
    assert offering['RecurringCharges']==[]
    identifier=offering['ReservedDBInstancesOfferingId']
    for i in range(23):
        api.purchase_reserved_db_instances_offering(ReservedDBInstancesOfferingId=identifier,ReservedDBInstanceId=f'local-{i:02}')
    error('ReservedDBInstanceAlreadyExists',api.purchase_reserved_db_instances_offering,ReservedDBInstancesOfferingId=identifier,ReservedDBInstanceId='local-00')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_reservation BEFORE INSERT ON rds_resources WHEN NEW.kind='ri' BEGIN SELECT RAISE(ABORT,'reservation admission'); END")
    error('InternalError',api.purchase_reserved_db_instances_offering,ReservedDBInstancesOfferingId=identifier,ReservedDBInstanceId='failed')
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_reservation')
    pages=list(api.get_paginator('describe_reserved_db_instances').paginate(PaginationConfig={'PageSize':20}))
    rows=[r for p in pages for r in p['ReservedDBInstances']]
    assert len(rows)==23 and len({r['LeaseId'] for r in rows})==23
    error('InvalidParameterValue',api.describe_reserved_db_instances,Marker=pages[0]['Marker'],ProductDescription='postgresql')
    process.kill();process.wait(timeout=10);emulator()
    assert offers(api,ReservedDBInstancesOfferingId=identifier)==[offering]
    assert api.describe_reserved_db_instances()['ReservedDBInstances']==rows
    expired=(datetime.now(timezone.utc)-timedelta(seconds=94608001)).isoformat()
    with sqlite3.connect(database) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.StartTime',?) WHERE kind='ri' AND name='local-00'",[expired])
    assert api.describe_reserved_db_instances(ReservedDBInstanceId='local-00')['ReservedDBInstances'][0]['State']=='retired'
    generated=api.purchase_reserved_db_instances_offering(ReservedDBInstancesOfferingId=identifier)['ReservedDBInstance']
    assert generated['ReservedDBInstanceId'] and generated['DBInstanceCount']==1
