import json
import os
import shutil
import subprocess
import time
from pathlib import Path

from test_xray import client,segment,put,summaries,window


def test_terraform_xray_sampling_import_update_restart_destroy(emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_XRAY_BINARY')
    process,endpoint,_=emulator(executable=binary);api=client(endpoint)
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/xray',work)
    def run(command,*args):
        result=subprocess.run([terraform,command,'-input=false','-no-color',*args],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    name=outputs['rule_name']['value'];arn=outputs['rule_arn']['value']
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'ManagedBy','Value':'Terraform'},{'Key':'Revision','Value':'one'}]
    trace=segment('orders-one');assert put(api,trace)==[]
    assert summaries(api,**window(),FilterExpression='service("orders-one")')[0]['Id']==trace['trace_id']
    subprocess.run([terraform,'state','rm','aws_xray_sampling_rule.application'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_xray_sampling_rule.application',name)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=revision=two','-var=fixed_rate=0.75','-var=resource_arn=arn:aws:lambda:us-east-1:000000000000:function:orders']
    run('apply','-auto-approve',*variables)
    current=next(v['SamplingRule'] for v in api.get_sampling_rules()['SamplingRuleRecords'] if v['SamplingRule']['RuleName']==name)
    assert current['FixedRate']==.75 and current['ServiceName']=='orders-two'
    assert current['ResourceARN'].endswith(':orders') and current['Attributes']=={'environment':'local','revision':'two'}
    targets=api.get_sampling_targets(SamplingStatisticsDocuments=[{'RuleName':name,'ClientID':'0123456789abcdef01234567','Timestamp':time.time(),'RequestCount':5,'SampledCount':1,'BorrowCount':1}])
    assert targets['SamplingTargetDocuments'][0]['FixedRate']==.75
    modified=targets['LastRuleModification']
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert api.batch_get_traces(TraceIds=[trace['trace_id']])['Traces'][0]['Segments'][0]['Document']==json.dumps(trace)
    run('destroy','-auto-approve',*variables)
    assert [v['SamplingRule']['RuleName'] for v in api.get_sampling_rules()['SamplingRuleRecords']]==['Default']
    assert api.get_sampling_targets(SamplingStatisticsDocuments=[])['LastRuleModification']>=modified
    assert api.batch_get_traces(TraceIds=[trace['trace_id']])['Traces']
