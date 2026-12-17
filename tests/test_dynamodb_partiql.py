"""SDK coverage for DynamoDB's PartiQL statement, batch and transaction APIs.

Examples follow the AWS ql-reference select/insert/update/delete pages and
ql-reference.multiplestatements.batching/transactions documentation.
"""
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import client, table


def fail(code, operation, **kwargs):
    with pytest.raises(ClientError) as caught:
        operation(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


def statement(sql, *parameters, **kwargs):
    return dict(Statement=sql, **({'Parameters': list(parameters)} if parameters else {}), **kwargs)


def test_document_literals_parameters_insert_update_delete_and_restart(emulator):
    process, endpoint, _ = emulator(); ddb = client(endpoint); table(ddb, sort=True)
    insert = statement('INSERT INTO "records" VALUE {\'pk\': ?, \'sk\': 1, \'count\': 2, \'nested\': {\'items\': [1, true, null]}, \'tags\': <<\'a\', \'b\'>>}', {'S': "O'Brien; SELECT * FROM other"})
    assert ddb.execute_statement(**insert)['Items'] == []
    fail('DuplicateItemException', ddb.execute_statement, **insert)
    key = {'S': "O'Brien; SELECT * FROM other"}
    result = ddb.execute_statement(**statement('UPDATE "records" SET "count"="count"+? SET nested.items[0]=? WHERE pk=? AND sk=1 RETURNING ALL NEW *', {'N':'3'}, {'N':'42'}, key))
    assert result['Items'][0]['count'] == {'N':'5'}
    assert result['Items'][0]['nested']['M']['items']['L'] == [{'N':'42'}, {'BOOL':True}, {'NULL':True}]
    process.kill(); process.wait(timeout=10); emulator()
    result = ddb.execute_statement(**statement('SELECT "count", nested.items[0] FROM "records" WHERE pk=? AND sk=1', key))
    assert result['Items'] == [{'count':{'N':'5'}, 'nested':{'M':{'items':{'L':[{'N':'42'}]}}}}]
    deleted = ddb.execute_statement(**statement('DELETE FROM "records" WHERE pk=? AND sk=? RETURNING ALL OLD *', key, {'N':'1'}))
    assert deleted['Items'][0]['tags'] == {'SS':['a','b']}
    assert ddb.execute_statement(**statement('SELECT * FROM "records"'))['Items'] == []


def test_aws_music_repeated_set_example(emulator):
    _, endpoint, _ = emulator(); ddb = client(endpoint)
    ddb.create_table(TableName='Music', KeySchema=[{'AttributeName':'Artist','KeyType':'HASH'},{'AttributeName':'SongTitle','KeyType':'RANGE'}], AttributeDefinitions=[{'AttributeName':'Artist','AttributeType':'S'},{'AttributeName':'SongTitle','AttributeType':'S'}], BillingMode='PAY_PER_REQUEST')
    ddb.execute_statement(Statement='INSERT INTO "Music" VALUE {\'Artist\':\'Acme Band\',\'SongTitle\':\'PartiQL Rocks\'}')
    ddb.execute_statement(Statement='UPDATE "Music" SET AwardsWon=1 SET AwardDetail={\'Grammys\':[2020,2018]} WHERE Artist=\'Acme Band\' AND SongTitle=\'PartiQL Rocks\'')
    item = ddb.get_item(TableName='Music', Key={'Artist':{'S':'Acme Band'},'SongTitle':{'S':'PartiQL Rocks'}})['Item']
    assert item['AwardsWon'] == {'N':'1'} and item['AwardDetail'] == {'M':{'Grammys':{'L':[{'N':'2020'},{'N':'2018'}]}}}


def test_select_filters_sort_projection_capacity_and_cursor_scope(emulator):
    _, endpoint, _ = emulator(); ddb = client(endpoint); table(ddb, sort=True)
    for pk in ['a','b']:
        for i in range(5):
            ddb.put_item(TableName='records', Item={'pk':{'S':pk},'sk':{'N':str(i)},'even':{'BOOL':i%2==0}})
    request = statement('SELECT pk, sk FROM "records" WHERE pk=? AND sk BETWEEN 0 AND 4 AND even=? ORDER BY sk DESC', {'S':'a'}, {'BOOL':True}, Limit=2, ReturnConsumedCapacity='TOTAL')
    values=[]; pages=[]
    while True:
        page=ddb.execute_statement(**request); pages.append(page); values += [int(item['sk']['N']) for item in page['Items']]
        assert page['ConsumedCapacity']['TableName']=='records'
        if 'NextToken' not in page: break
        request['NextToken']=page['NextToken']
    assert values == [4,2,0] and len(pages)==3
    token=pages[0]['NextToken']
    fail('ValidationException', ddb.execute_statement, **dict(request, Parameters=[{'S':'b'},{'BOOL':True}], NextToken=token))
    fail('ValidationException', ddb.execute_statement, Statement='SELECT * FROM "records"', NextToken='broken')
    assert len(ddb.execute_statement(Statement="SELECT * FROM records WHERE pk IN ['a','b'] AND sk >= 3")['Items']) == 4
    assert ddb.execute_statement(Statement='SELECT * FROM records WHERE even=false', Limit=1)['Items']==[]


def test_conditions_missing_items_and_statement_validation(emulator):
    _, endpoint, _ = emulator(); ddb=client(endpoint); table(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'present'},'n':{'N':'1'}})
    error=fail('ConditionalCheckFailedException',ddb.execute_statement,Statement="UPDATE records SET n=2 WHERE pk='present' AND n=0",ReturnValuesOnConditionCheckFailure='ALL_OLD')
    assert error['Item']['n']=={'N':'1'}
    fail('ConditionalCheckFailedException',ddb.execute_statement,Statement="UPDATE records SET n=2 WHERE pk='missing'")
    for sql in ["UPDATE records SET n=2", "DELETE FROM records", "SELECT * FROM records; DELETE FROM records", "SELECT * FROM records WHERE pk=?", "INSERT INTO records VALUE {'pk':'x','pk':'y'}", "SELECT * FROM records ORDER BY pk", "SELECT * FROM records WHERE pk='unterminated"]:
        fail('ValidationException',ddb.execute_statement,Statement=sql)
    fail('ValidationException',ddb.execute_statement,Statement='SELECT * FROM records',Parameters=[{'N':'1'}])
    assert ddb.scan(TableName='records')['Items']==[{'pk':{'S':'present'},'n':{'N':'1'}}]


def test_batch_per_statement_errors_and_read_write_restrictions(emulator):
    _, endpoint, _ = emulator(); ddb=client(endpoint); table(ddb)
    entries=[statement("INSERT INTO records VALUE {'pk':'one','n':1}"),statement("INSERT INTO records VALUE {'pk':'one','n':2}"),statement("UPDATE records SET n=3 WHERE pk='missing'"),statement("INSERT INTO records VALUE {'pk':'two'}")]
    response=ddb.batch_execute_statement(Statements=entries,ReturnConsumedCapacity='TOTAL')
    assert [v.get('Error',{}).get('Code') for v in response['Responses']]==[None,'DuplicateItem','ConditionalCheckFailed',None]
    assert len(response['ConsumedCapacity'])==2
    reads=ddb.batch_execute_statement(Statements=[statement("SELECT n FROM records WHERE pk='one'"),statement("SELECT * FROM records WHERE pk='absent'"),statement('SELECT * FROM records')])['Responses']
    assert reads[0]['Item']=={'n':{'N':'1'}} and 'Item' not in reads[1]
    assert reads[2]['Error']['Code']=='ValidationError'
    fail('ValidationException',ddb.batch_execute_statement,Statements=[entries[0],statement("SELECT * FROM records WHERE pk='one'")])
    fail('ValidationException',ddb.batch_execute_statement,Statements=[entries[0]]*26)


def test_transactions_exists_atomic_rollback_streams_and_idempotency(emulator):
    _, endpoint, database=emulator(); ddb=client(endpoint); table(ddb,StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})
    ddb.put_item(TableName='records',Item={'pk':{'S':'guard'},'version':{'N':'1'}})
    entries=[statement("INSERT INTO records VALUE {'pk':'created','n':1}"),statement("EXISTS(SELECT * FROM records WHERE pk='guard' AND version=?)",{'N':'2'})]
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0]
    error=fail('TransactionCanceledException',ddb.execute_transaction,TransactStatements=entries,ClientRequestToken='atomic')
    assert [v['Code'] for v in error['CancellationReasons']]==['None','ConditionalCheckFailed']
    assert 'Item' not in ddb.get_item(TableName='records',Key={'pk':{'S':'created'}})
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0]==before
    entries[1]['Parameters']=[{'N':'1'}]
    ddb.execute_transaction(TransactStatements=entries,ClientRequestToken='atomic')
    ddb.execute_transaction(TransactStatements=entries,ClientRequestToken='atomic')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0]==before+1
    fail('IdempotentParameterMismatchException',ddb.execute_transaction,TransactStatements=[statement("INSERT INTO records VALUE {'pk':'other'}")],ClientRequestToken='atomic')
    response=ddb.execute_transaction(TransactStatements=[statement("SELECT n FROM records WHERE pk='created'"),statement("SELECT * FROM records WHERE pk='absent'")])
    assert response['Responses']==[{'Item':{'n':{'N':'1'}}},{}]
    fail('ValidationException',ddb.execute_transaction,TransactStatements=[statement("SELECT * FROM records WHERE pk='guard'"),entries[0]])
    fail('ValidationException',ddb.execute_transaction,TransactStatements=[statement("UPDATE records SET n=2 WHERE pk='created'")]*2)


def test_secondary_indexes_stream_images_and_batch_validation(emulator):
    from test_dynamodb_indexes import indexed_table
    _, endpoint, database=emulator(); ddb=client(endpoint); indexed_table(ddb)
    ddb.update_table(TableName='records',StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})
    ddb.execute_statement(Statement="INSERT INTO records VALUE {'pk':'a','sk':1,'bucket':'before','rank':2,'payload':'old'}")
    ddb.execute_statement(Statement="UPDATE records SET bucket='after' SET payload='new' WHERE pk='a' AND sk=1")
    assert ddb.execute_statement(Statement='SELECT * FROM "records"."by-group" WHERE bucket=\'before\'')['Items']==[]
    result=ddb.execute_statement(Statement='SELECT payload FROM "records"."by-group" WHERE bucket=\'after\' ORDER BY rank DESC')['Items']
    assert result==[{'payload':{'S':'new'}}]
    fail('ValidationException',ddb.execute_statement,Statement='SELECT * FROM "records"."by-group" WHERE bucket=\'after\'',ConsistentRead=True)
    # Invalid middle writes cannot leak index/stream changes into a successful batch.
    response=ddb.batch_execute_statement(Statements=[statement("UPDATE records SET rank='wrong-type' WHERE pk='a' AND sk=1"),statement('SELECT syntax broken'),statement("DELETE FROM records WHERE pk='a' AND sk=1")])
    assert [v.get('Error',{}).get('Code') for v in response['Responses']]==['ValidationError','ValidationError',None]
    assert ddb.execute_statement(Statement='SELECT * FROM "records"."by-group"')['Items']==[]
    with sqlite3.connect(database) as db:
        import json
        records=[json.loads(row[0]) for row in db.execute('SELECT document FROM dynamodb_stream_records ORDER BY seq')]
    assert [v['eventName'] for v in records]==['INSERT','MODIFY','REMOVE']
    assert records[1]['dynamodb']['OldImage']['bucket']=={'S':'before'}
    assert records[1]['dynamodb']['NewImage']['bucket']=={'S':'after'}


def test_missing_null_numeric_literals_and_predicate_semantics(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);table(ddb)
    for item in ["{'pk':'one','v':null,'n':-1.25}","{'pk':'two','v':false,'n':2e3}","{'pk':'three'}"]:
        ddb.execute_statement(Statement='INSERT INTO records VALUE '+item)
    assert ddb.execute_statement(Statement='SELECT pk FROM records WHERE v IS NULL')['Items']==[{'pk':{'S':'one'}}]
    assert ddb.execute_statement(Statement='SELECT pk FROM records WHERE v IS MISSING')['Items']==[{'pk':{'S':'three'}}]
    assert ddb.execute_statement(Statement='SELECT pk FROM records WHERE v IS NOT NULL')['Items']==[{'pk':{'S':'two'}}]
    assert ddb.execute_statement(Statement='SELECT pk FROM records WHERE n < -1')['Items']==[{'pk':{'S':'one'}}]
    assert ddb.execute_statement(Statement="SELECT * FROM records WHERE pk='one' AND pk='two'")['Items']==[]
    fail('ValidationException',ddb.execute_statement,Statement="INSERT INTO records VALUE {'pk':'four'} WHERE pk='no'")
    fail('ValidationException',ddb.execute_transaction,TransactStatements=[statement("SELECT * FROM records WHERE pk='one' ORDER BY pk")])


def test_one_megabyte_pages_and_exact_transaction_token_requests(emulator):
    process,endpoint,_=emulator();ddb=client(endpoint);table(ddb)
    for index in range(4):
        ddb.execute_statement(**statement("INSERT INTO records VALUE {'pk':?,'payload':?}",{'S':str(index)},{'S':'x'*300000}))
    page=ddb.execute_statement(Statement='SELECT pk FROM records',ConsistentRead=True)
    assert len(page['Items'])==3 and 'NextToken' in page
    process.kill();process.wait(timeout=10);emulator()
    next_page=ddb.execute_statement(Statement='SELECT pk FROM records',ConsistentRead=True,NextToken=page['NextToken'])
    assert next_page['Items']==[{'pk':{'S':'3'}}] and 'NextToken' not in next_page
    assert ddb.execute_statement(Statement="SELECT pk FROM records WHERE '0'=pk")['Items']==[{'pk':{'S':'0'}}]
    first=statement("UPDATE records SET payload='once' WHERE pk='0'")
    ddb.execute_transaction(TransactStatements=[first],ClientRequestToken='original-sql')
    fail('IdempotentParameterMismatchException',ddb.execute_transaction,TransactStatements=[statement("UPDATE records SET payload = 'once' WHERE pk='0'")],ClientRequestToken='original-sql')


def test_documented_set_helpers_list_append_and_operand_errors(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);table(ddb)
    ddb.execute_statement(Statement="INSERT INTO records VALUE {'pk':'band','members':<<'one','two'>>,'awards':{'years':[2020,2018]}}")
    result=ddb.execute_statement(Statement="UPDATE records SET members=SET_ADD(members, <<'two','three'>>) SET awards.years=LIST_APPEND(awards.years,[2016]) WHERE pk='band' RETURNING ALL NEW *")['Items'][0]
    assert result['members']=={'SS':['one','two','three']}
    assert result['awards']=={'M':{'years':{'L':[{'N':'2020'},{'N':'2018'},{'N':'2016'}]}}}
    result=ddb.execute_statement(Statement="UPDATE records SET members=SET_DELETE(members, <<'one','absent'>>) SET missing=SET_ADD(missing, <<1,2>>) WHERE pk='band' RETURNING ALL NEW *")['Items'][0]
    assert result['members']=={'SS':['two','three']} and result['missing']=={'NS':['1','2']}
    ddb.execute_statement(Statement="UPDATE records SET absent=SET_DELETE(absent, <<1>>) WHERE pk='band'")
    before=ddb.get_item(TableName='records',Key={'pk':{'S':'band'}})['Item'];assert 'absent' not in before
    for expression in ['members=SET_ADD(members, <<1>>)', 'members=SET_ADD(members, 1)', "members=SET_DELETE(members, ['two'])", "members=LIST_APPEND(members, ['four'])", "absent=LIST_APPEND(absent, [1])", "awards.years=SET_ADD(awards.years, <<1>>)"]:
        fail('ValidationException',ddb.execute_statement,Statement="UPDATE records SET "+expression+" WHERE pk='band'")
        assert ddb.get_item(TableName='records',Key={'pk':{'S':'band'}})['Item']==before
    ddb.execute_transaction(TransactStatements=[statement("UPDATE records SET members=SET_DELETE(members, <<'two','three'>>) WHERE pk='band'")])
    assert 'members' not in ddb.get_item(TableName='records',Key={'pk':{'S':'band'}})['Item']


def test_compound_sort_conditions_keep_order_and_evaluation_limit(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);table(ddb,sort=True)
    for i in range(6): ddb.put_item(TableName='records',Item={'pk':{'S':'a'},'sk':{'N':str(i)}})
    sql="SELECT sk FROM records WHERE pk='a' AND sk >= 1 AND sk < 4 ORDER BY sk DESC"
    request=statement(sql,Limit=1);found=[]
    while True:
        result=ddb.execute_statement(**request);found.extend(result['Items'])
        if 'NextToken' not in result:break
        request['NextToken']=result['NextToken']
    assert found==[{'sk':{'N':'3'}},{'sk':{'N':'2'}},{'sk':{'N':'1'}}]


def test_concurrent_conditional_updates_and_streams_are_atomic(emulator):
    from concurrent.futures import ThreadPoolExecutor
    from test_dynamodb_streams import setup, records

    _, endpoint, _ = emulator()
    ddb, streams, arn, shard = setup(endpoint, 'Jobs')
    ddb.execute_statement(Statement="INSERT INTO Jobs VALUE {'pk':'expired','remaining':100}")
    request = statement('UPDATE "Jobs" SET remaining=remaining-? WHERE pk=? AND remaining>?',
                        {'N':'1'}, {'S':'expired'}, {'N':'0'})

    def decrement(_):
        try:
            ddb.execute_statement(**request)
            return True
        except ClientError as error:
            assert error.response['Error']['Code'] == 'ConditionalCheckFailedException'
            return False

    with ThreadPoolExecutor(max_workers=8) as workers:
        outcomes = list(workers.map(decrement, range(200)))
    assert outcomes.count(True) == 100
    assert outcomes.count(False) == 100
    result = ddb.execute_statement(Statement="SELECT remaining FROM Jobs WHERE pk='expired'", ConsistentRead=True)
    assert result['Items'] == [{'remaining':{'N':'0'}}]
    changes = records(streams, arn, shard)
    assert len(changes) == 101
    assert [change['eventName'] for change in changes] == ['INSERT'] + ['MODIFY'] * 100
    assert [int(change['dynamodb']['NewImage']['remaining']['N']) for change in changes] == list(range(100, -1, -1))
    assert [int(change['dynamodb']['OldImage']['remaining']['N']) for change in changes[1:]] == list(range(100, 0, -1))
