"""Retained batch programs through real Core tools and the acceptance protocol.

Fixture boundary: frozen member records, stable occurrence mappings and an offline Batch Test Acceptor
role are seeded; no review, deployment or acceptance outcome is invented. Artifact
creation, scratch reclamation, managed tool calls, execution and result inbox are real.
Run: python3 -ISB tests/batch_case_transport.py /path/to/ascin
"""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'flow'), str(ROOT/'tests')]
from git_pin import hub, fixture_repository
from tool_revisions import wait
from acceptance_program import exchange, FixtureBroker
from ascin_flow import Client, encode
from scenario_flow import fixture_issue

ROLE = 'batch-test-acceptor.fixture.v1'
OPEN = {'receiver':'ascin.coordination','job_type':'ascin.case.v1'}


def invoke(api, ident, job, tool, inputs):
    api('/invocations/'+ident, {'job':job,'tool':tool,'input':inputs})
    result=wait(api,ident)
    assert result['state']=='succeeded',result
    return result


def put(api, ident, job, text):
    return invoke(api,ident,job,'artifact.put.v1',{'content':text,
        'sha256':hashlib.sha256(text.encode()).hexdigest()})['result']


def record(db, case, section, content, receipt, revision=1):
    db.execute('INSERT INTO case_record_revisions VALUES(?,?,?,?,?,?,?,?)',
        (case,section,revision,encode(content),'fixture:accepted-placement',None,'fixture-reviewed-pin',receipt))


def program(member):
    return '''import json,sys
start=json.loads(sys.stdin.readline())
assert start['binding']['issue']==%r
print(json.dumps({'id':'fixture','operation':'action','action':'read-fixture','arguments':{}}),flush=True)
fixture=json.loads(sys.stdin.readline())
assert fixture['fields']['member']==%r and fixture['fields']['value']==%r
print(json.dumps({'assertions':[{'id':%r,'passed':True,'evidence':['fixture']}]}),flush=True)
''' % (member,member,'frozen-'+member,'criterion-'+member)


def exercise(root):
    repo=fixture_repository(root/'repo'); state=root/'core'; gate=root/'provider-ready'
    peer=(ROOT/'tests/fake_codex.py').read_text()
    peer=peer.replace('steps=json.loads(instruction)',
        'import time\n            while not os.path.exists('+repr(str(gate))+'): time.sleep(.02)\n            steps=json.JSONDecoder().raw_decode(instruction)[0]')
    peer=peer.replace('receipts=[]','receipts=[]; values=[]').replace('receipts.append(receipt["id"])','receipts.append(receipt["id"]); values.append(receipt)')
    peer=peer.replace('call(100+len(receipts),name.replace', 'if set(args)=={"__artifact_from"}: args=values[args["__artifact_from"]]["result"]["content"]["artifact"]\n            call(100+len(receipts),name.replace')
    peer=peer.replace('assert receipt["state"]=="succeeded",receipt',
        'assert receipt["state"]==("failed" if len(receipts)==0 else "succeeded"),receipt')
    launcher=root/'offline-provider'; launcher.write_text('#!'+sys.executable+'\n'+peer);launcher.chmod(0o700)
    previous=os.environ.get('ASCIN_CODEX_BIN');os.environ['ASCIN_CODEX_BIN']=str(launcher)
    previous_headless=os.environ.get('ASCIN_CODEX_HEADLESS_WORKERS');os.environ['ASCIN_CODEX_HEADLESS_WORKERS']='1'
    try:
        # Initialize schema, then seed the fixture role while Core is stopped.
        with hub(repo,state): pass
        with sqlite3.connect(state/'coordination.sqlite') as db:
            db.execute("INSERT INTO agent_roles VALUES(?,?,'Read frozen member programs','Return scoped evidence','ascin.case.v1','ascin.build-sources.v3','sol-6.1-medium.v1')",(ROLE,'Fixture Batch Test Acceptor'))
            for tool in ('artifact.read.v1','case.record.read.v1'):
                db.execute('INSERT INTO agent_actions VALUES(?,?)',(ROLE,tool))
            db.execute('INSERT INTO role_completion VALUES(?,?)',(ROLE,'artifact.read.v1'))
            for tool in ('scratch.write.v1','scratch.clear.v1'):
                db.execute("INSERT OR IGNORE INTO job_actions VALUES('ascin.case.v1',?,'','')",(tool,))
        with hub(repo,state) as api:
            api('/participants/fixture-batch-owner',{'receiver':'ascin.coordination','role':ROLE,'token_sha256':hashlib.sha256(b'fixture-batch-token').hexdigest()})
            for job in ('member-one','member-two','unrelated','batch-worker','fresh-batch-worker'):
                api('/jobs/'+job,OPEN)
            refs={};fixtures={}
            for member in ('one','two'):
                job='member-'+member
                refs[member]=put(api,'program-'+member,job,program(member))
                fixtures[member]=put(api,'fixture-'+member,job,encode({'member':member,'value':'frozen-'+member}))
                invoke(api,'scratch-'+member,job,'scratch.write.v1',{'name':'program.py','content':program(member)})
                invoke(api,'clear-'+member,job,'scratch.clear.v1',{})
            wrong=put(api,'unselected','unrelated','private unselected program')
            generation=put(api,'generation','batch-worker','{}')['invocation']
            put(api,'different-prior-0','batch-worker','{}')
            put(api,'different-prior-1','fresh-batch-worker','{}')
        # Already-accepted placement boundary: immutable pins, no acceptance pass is seeded.
        with sqlite3.connect(state/'coordination.sqlite') as db:
            db.execute("INSERT INTO logical_cases VALUES(?,'{}','{}')",(generation,))
            db.execute("UPDATE jobs SET owner='fixture-batch-owner' WHERE id IN ('batch-worker','fresh-batch-worker')")
            for n,member in enumerate(('one','two')):
                db.execute("INSERT INTO logical_cases VALUES(?,'{}','{}')",('program-'+member,))
                record(db,'program-'+member,'draft/tester/program',{'artifact':refs[member]},'program-'+member)
                pointer={'case':'program-'+member,'section':'reviewed/manifest','revision':7+n,'sha256':'frozen-'+member,'entries':2}
                record(db,generation,'reviewed/frozen-member-'+str(n),pointer,generation)
                for i,(purpose,ref) in enumerate((('installed_program',refs[member]),('fixture',fixtures[member]))):
                    record(db,generation,f'reviewed/frozen-member-{n}-artifact-{i}',
                        {'member':member,'manifest_revision':7+n,'purpose':purpose,'artifact':ref},generation)
            # Dormant occurrence metadata is seeded while Core is stopped. The real
            # provision invocations and all their child calls are admitted afterward.
            for round_no in range(2):
                ident='acceptor-'+str(round_no)
                db.execute("INSERT INTO occurrences(id,issue,dispatcher,worker,definition,request) VALUES(?,?,'fixture-flow','fixture-batch-owner','fixture-route','{}')",(ident,'different-prior-'+str(round_no)))
                db.execute('INSERT INTO batch_case_occurrences VALUES(?,?)',(ident,generation))
            assert db.execute('SELECT count(*) FROM job_scratch').fetchone()[0]==0
        sources={}
        for round_no,job in enumerate(('batch-worker','fresh-batch-worker')):
            ident='acceptor-'+str(round_no)
            gate.unlink(missing_ok=True)
            with hub(repo,state) as api:
                steps=[['artifact.read.v1',wrong]]
                for n,member in enumerate(('one','two')):
                    program_record=len(steps)
                    fixture_record=program_record+2
                    steps += [['case.record.read.v1',{'section':f'reviewed/frozen-member-{n}-artifact-0'}],
                              ['artifact.read.v1',{'__artifact_from':program_record}],
                              ['case.record.read.v1',{'section':f'reviewed/frozen-member-{n}-artifact-1'}],
                              ['artifact.read.v1',{'__artifact_from':fixture_record}]]
                api('/invocations/'+ident,{'job':job,'tool':'agent.provision.v1','input':{'role':ROLE,'instructions':encode(steps)}})
                deadline=time.monotonic()+15
                while time.monotonic()<deadline:
                    assignment=api('/assignments/'+ident)
                    if assignment['state']=='running':break
                    time.sleep(.02)
                else:raise AssertionError('provider never started')
                gate.touch()
                try: settled=wait(api,ident)
                except AssertionError: raise AssertionError(api('/assignments/'+ident))
                assert settled['state']=='succeeded',(settled,api('/assignments/'+ident),[api('/invocations/'+c) for c in api('/assignments/'+ident)['calls']])
                assignment=api('/assignments/'+ident)
                calls=[api('/invocations/'+call) for call in assignment['calls']]
                assert calls[0]['state']=='failed' and 'artifact' in calls[0]['detail'],calls[0]
                for n,member in enumerate(('one','two')):
                    header,source,fixture_header,fixture=calls[1+n*4:5+n*4]
                    assert header['result']['content']['manifest_revision']==7+n
                    assert fixture_header['result']['content']['artifact']==fixtures[member]
                    assert source['result']['reference']==refs[member]
                    sources[member]=(source['result']['content'],json.loads(fixture['result']['content']))
                if round_no==0:
                    # A later member draft cannot rewrite the frozen batch section.
                    draft=put(api,'later-draft','member-one','new draft must never execute')
            if round_no==0:
                with sqlite3.connect(state/'coordination.sqlite') as db:
                    record(db,'program-one','draft/tester/program',{'artifact':draft},'later-draft',revision=2)
        # Fresh receiver process executes the bytes retrieved by the fresh managed worker.
        # exchange is the production protocol/ledger validator. This test uses a local
        # subprocess rather than bwrap: sandbox/install qualification belongs elsewhere.
        with hub(repo,state) as api:
            token='isolated-result-reader-token'
            tokenfile=root/'result-reader';tokenfile.write_text(token)
            api('/participants/result-reader',{'receiver':'ascin.coordination','role':'maintainer.v2','token_sha256':hashlib.sha256(token.encode()).hexdigest()})
            reader=Client(api.url,token)
            reader.call('PUT','/jobs/results-inbox',{'receiver':'ascin.coordination','job_type':'ascin.development.v1'})
            for member,(source,fixture) in sources.items():
                binding={'batch':'frozen-batch','issue':member,'target':{'generation':44,'release':'fixture-combined-build'},'recipe':refs[member],'hub':'isolated-core'}
                directory=root/('execute-'+member);directory.mkdir()
                script=directory/'program.py';script.write_text(source)
                def retain(path,value):path.write_text(encode(value))
                def execute(ident,request):
                    assert request=={'id':'fixture','operation':'action','action':'read-fixture','arguments':{}}
                    return {'fields':fixture,'receipts':['retained-fixture-'+member]}
                with subprocess.Popen([sys.executable,'-ISBu',script],stdin=subprocess.PIPE,stdout=subprocess.PIPE) as child:
                    verified=exchange(child,binding,['criterion-'+member],execute,retain,directory)
                assert verified[0]['passed'] and verified[0]['receipts']
                # Missing required coverage and an observed fixture mismatch both hold;
                # neither produces a passing assertion ledger or result-inbox packet.
                for negative in ('missing-criterion','failing-fixture'):
                    failed_dir=root/('reject-'+member+'-'+negative);failed_dir.mkdir()
                    required=['not-proved'] if negative=='missing-criterion' else ['criterion-'+member]
                    def bad_execute(ident,request):
                        answer=execute(ident,request)
                        if negative=='failing-fixture':
                            answer={**answer,'fields':{**answer['fields'],'value':'observed mismatch'}}
                        return answer
                    with subprocess.Popen([sys.executable,'-ISBu',script],stdin=subprocess.PIPE,
                                          stdout=subprocess.PIPE,stderr=subprocess.DEVNULL) as child:
                        try:
                            exchange(child,binding,required,bad_execute,retain,failed_dir)
                        except ValueError:
                            pass
                        else:
                            raise AssertionError('unproved program was accepted: '+negative)
                        finally:
                            if child.poll() is None: child.kill()
                assert reader.call('GET','/jobs/results-inbox/messages?issue='+fixture_issue({**binding,'combined_recipe':binding['recipe']}))==[]
                scoped=fixture_issue({**binding,'combined_recipe':binding['recipe']})
                body={'issue':scoped,'member':member,'criterion':'criterion-'+member,'build':binding['target'],
                      'program':refs[member],'assertions':verified}
                reader.call('PUT','/jobs/results-inbox/messages/result-'+member,{'topic':'fixture.batch-result','body':body})
                broker=FixtureBroker(SimpleNamespace(url=api.url),{'identities':{'results':{'credential_file':str(tokenfile),'routes':[{'method':'GET','path':'/jobs/results-inbox/messages','fixture_case':True}]}}},binding,directory,retain)
                # Actual Core issue filtering: a different member's result is excluded.
                response=broker.execute('read-results',{'id':'read-results','operation':'request','identity':'results','method':'GET','path':'/jobs/results-inbox/messages'})
                assert response['status']==200,response
                results=response['body']
                assert len(results)==1 and results[0]['body']==body
                assert reader.call('GET','/jobs/results-inbox/messages?issue=unrelated')==[]
                assert len(list(directory.glob('test-*.json')))==1
            assert len(reader.call('GET','/jobs/results-inbox/messages'))==2
    finally:
        if previous is None:os.environ.pop('ASCIN_CODEX_BIN',None)
        else:os.environ['ASCIN_CODEX_BIN']=previous
        if previous_headless is None:os.environ.pop('ASCIN_CODEX_HEADLESS_WORKERS',None)
        else:os.environ['ASCIN_CODEX_HEADLESS_WORKERS']=previous_headless


if __name__=='__main__':
    with tempfile.TemporaryDirectory(prefix='batch-case-transport-') as folder:
        exercise(Path(folder))
    print('two frozen programs retrieved and executed; scoped result evidence retained')
