"""Shared utility context through guarded recovery and real managed case tools.

Frozen member acceptance and occurrence linkage are fixture boundaries. Plans and
artifact bytes are retrieved by an offline managed worker through registered
case.record.read.v1/artifact.read.v1, including after a Core restart. No installed
acceptance or human approval is represented by this regression.
"""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'flow'),str(ROOT/'tests')]
from git_pin import hub,fixture_repository
from batch_case_transport import put,record
from tool_revisions import wait
from ascin_flow import encode
from installed_checks import batch_plan
from owner_test_scope import call,denied

ROLE='shared-utility-reader.fixture.v1'
OPEN={'receiver':'ascin.coordination','job_type':'ascin.case.v1'}


def exercise(root, *, large=False):
    root.mkdir()
    names=("one","two")+tuple(("member-"+str(i)+"-"+"x"*64)[:64] for i in range(14)) if large else ("one","two")
    ids={member:[(member[:8]+"-criterion-"+str(i)+"-"+"x"*40)[:40] for i in range(8)] if large else ["a","b"] if member=="one" else ["c","d"] for member in names}
    anchor=ids["one"][0]
    repo=fixture_repository(root/'repo');state=root/'core';gate=root/'provider-ready'
    peer=(ROOT/'tests/fake_codex.py').read_text()
    peer=peer.replace('steps=json.loads(instruction)',
        'import time\n            while not os.path.exists('+repr(str(gate))+'): time.sleep(.02)\n            steps=json.JSONDecoder().raw_decode(instruction)[0]')
    peer=peer.replace('import json','import json,hashlib')
    peer=peer.replace('receipts=[]','receipts=[]; values=[]')
    peer=peer.replace('assert receipt["state"]=="succeeded",receipt',
        'assert receipt["state"]==("failed" if steps[len(receipts)][1].get("__denied") else "succeeded"),receipt')
    peer=peer.replace('receipts.append(receipt["id"])','receipts.append(receipt["id"]); values.append(receipt)')
    peer=peer.replace('        receipts.append(receipt["id"])', '        if msg["id"]>=1000:\n            page_text+=receipt["result"]["content"]["text"];page_number+=1\n            if page_number<paging["pages"]:\n                call(10000+100*len(receipts)+page_number,"case_record_read_v1",{"section":paging["page_section_prefix"]+str(page_number),"revision":1});continue\n            assert hashlib.sha256(page_text.encode()).hexdigest()==paging["sha256"]\n            receipt=paging_receipt;receipt["result"]["content"]=json.loads(page_text)\n        elif isinstance(receipt.get("result",{}).get("content"),dict) and "page_section_prefix" in receipt["result"]["content"]:\n            paging_receipt=receipt;paging=receipt["result"]["content"];page_number=0;page_text=""\n            call(10000+100*len(receipts),"case_record_read_v1",{"section":paging["page_section_prefix"]+"0","revision":1});continue\n        receipts.append(receipt["id"])')
    peer=peer.replace('call(100+len(receipts),name.replace', '''if "__denied" in args: args={k:v for k,v in args.items() if k!="__denied"}
            if "__dependency" in args:
                matches=[e["reference"] for e in values[0]["result"]["entries"] if e["reference"].get("section","").startswith("reviewed/utility-dependency-v2-") and e["reference"]["section"].count("/")==1]
                assert len(matches)==1,matches
                args=matches[0]
            if "__from" in args:
                spec=args["__from"]; args=values[spec[0]]["result"]
                for field in spec[1:]: args=args[field]
            call(100+len(receipts),name.replace''')
    launcher=root/'offline-provider';launcher.write_text('#!'+sys.executable+'\n'+peer);launcher.chmod(0o700)
    previous={key:os.environ.get(key) for key in ('ASCIN_CODEX_BIN','ASCIN_CODEX_HEADLESS_WORKERS')}
    os.environ.update(ASCIN_CODEX_BIN=str(launcher),ASCIN_CODEX_HEADLESS_WORKERS='1')
    try:
        with hub(repo,state) as api:
            api('/participants/utility-reader',{'receiver':'ascin.coordination','role':'maintainer.v1',
                'token_sha256':hashlib.sha256(b'utility-reader-token').hexdigest()})
            for job in ('origin','unrelated','reader-before','reader-after')+tuple('member-'+str(i) for i in range(len(names))):
                api('/jobs/'+job,OPEN)
            refs={member:put(api,'evidence-'+str(i),'member-'+str(i),'frozen bytes for '+member) for i,member in enumerate(names)}
            wrong=put(api,'private-unrelated','unrelated','not selected')
            recipe=put(api,'partial-parent-recipe','unrelated','exact partial recipe')
            before_local=put(api,'before-local-evidence','reader-before','old assignment local evidence')
        old_section='reviewed/utility-dependency-'+hashlib.sha256(b'batch').hexdigest()
        original={'issue':'one','assertion':anchor,'case':'child','report':'approved-plan-request','recipe':recipe}
        members=[{'issue':member,'batch_acceptance':{'plan':{'criterion':'Requirement for '+member,
            'assertions':ids[member],'reason':'Deferred until the shared disposable can observe the frozen batch.'}},'case_manifest':{
            'case':member,'revision':7,'sha256':hashlib.sha256(member.encode()).hexdigest(),
            'entries':[{'purpose':'fixture','reference':refs[member]}]}} for member in names]
        for member in members:
            assert batch_plan(encode({'batch_acceptance':member['batch_acceptance']['plan']}))==member['batch_acceptance']['plan']
        proof={'source':'a'*40,'awaiting_utility':'utility.shared.v1','utility_requests':{'utility.shared.v1':original}}
        with sqlite3.connect(state/'coordination.sqlite') as db:
            db.execute("INSERT INTO agent_roles VALUES(?,?,'Read selected frozen context','Return scoped evidence','ascin.case.v1','ascin.build-sources.v3','sol-6.1-medium.v1')",(ROLE,'Fixture utility reader'))
            for tool in ('artifact.read.v1','case.record.read.v1'):db.execute('INSERT INTO agent_actions VALUES(?,?)',(ROLE,tool))
            db.execute('INSERT INTO role_completion VALUES(?,?)',(ROLE,'artifact.read.v1'))
            db.execute("UPDATE participants SET role=? WHERE id='utility-reader'",(ROLE,))
            db.execute("UPDATE jobs SET owner='utility-reader' WHERE id IN ('reader-before','reader-after')")
            for issue in names+('child',):
                db.execute("INSERT INTO calls(id,job,tool,state,input) VALUES(?,'origin','flow.start.v1','succeeded','{}')",(issue,))
            db.execute("INSERT INTO logical_cases VALUES('child','{}','{}')")
            legacy={'parent':'batch','utility':'utility.shared.v1','member':'one','assertion':anchor,
                'request_report':'approved-plan-request','approved_plan':members[0]['batch_acceptance']['plan'],
                'source':'a'*40,'revision':5,'artifact':recipe}
            if not large:record(db,'child',old_section,legacy,'child')
            db.execute('INSERT INTO production_batches VALUES(?,?,?,?,?,?,?,?)',('batch',encode({'revision':5}),encode(members),1,1,'queued',encode(proof),''))
            for ident in ('reader-before','reader-after'):
                db.execute("INSERT INTO occurrences(id,issue,parent,dispatcher,worker,definition,request) VALUES(?,'child',?,'fixture-flow','utility-reader','fixture-route','{}')",(ident,None if ident=='reader-before' else 'reader-before'))
        endpoint='/production-batches/batch/utility-dependencies/utility.shared.v1'
        update={'request':'select-both','child':'child','revision':5,'source':'a'*40,
            'expected_sha256':hashlib.sha256(encode(original).encode()).hexdigest(),
            'dependencies':[{'issue':member,'assertions':ids[member]} for member in names]}
        with hub(repo,state) as api:
            denied(403,lambda:call(api,'utility-reader-token',endpoint,update))
            for change in ({'revision':6},{'source':'b'*40},{'child':'other'},{'expected_sha256':'0'*64},
                {'dependencies':[{'issue':'one','assertions':[anchor]},{'issue':'unrelated','assertions':['c']}]},
                {'dependencies':[{'issue':'one','assertions':[anchor]},{'issue':'two','assertions':['not-approved']}]}):
                denied(409,lambda change=change:api(endpoint,{**update,**change}))
            # An active managed role blocks recovery until its original tool work settles.
            steps=([['case.record.read.v1',{'section':'reviewed/intake','revision':1}],['artifact.read.v1',before_local]] if large else
                   [['case.record.read.v1',{'section':old_section,'revision':1}],['artifact.read.v1',{'__from':[0,'content','artifact']}]])
            api('/invocations/reader-before',{'job':'reader-before','tool':'agent.provision.v1','input':{'role':ROLE,'instructions':encode(steps)}})
            deadline=time.monotonic()+15
            while api('/assignments/reader-before')['state']!='running':
                assert time.monotonic()<deadline;time.sleep(.02)
            denied(409,lambda:api(endpoint,update))
            gate.touch();before=wait(api,'reader-before')
            assert before['state']=='succeeded',(before,api('/assignments/reader-before'))
            upgraded=api(endpoint,update)
            assert upgraded['stage']=='queued' and upgraded['members']==members
            assert upgraded['proof']['utility_requests']['utility.shared.v1']['dependency_updates']['select-both']['previous']==original
            assert api(endpoint,update)==upgraded
            denied(409,lambda:api(endpoint,{**update,'dependencies':[{'issue':'one','assertions':[anchor]}]}))
            current=upgraded['proof']['utility_requests']['utility.shared.v1']
            denied(409,lambda:api(endpoint,{**update,'request':'second-update','expected_sha256':hashlib.sha256(encode(current).encode()).hexdigest()}))
        # A new process and assignment discover the additive catalog; there is no
        # copied plan/evidence payload in their instruction or process memory.
        with sqlite3.connect(state/'coordination.sqlite') as db:
            legacy_row=db.execute('SELECT content FROM case_record_revisions WHERE case_id=? AND section=?',('child',old_section)).fetchone()
            assert (legacy_row is None) if large else json.loads(legacy_row[0])==legacy
            section=db.execute("SELECT section FROM case_record_revisions WHERE case_id='child' AND section LIKE 'reviewed/utility-dependency-v2-%' AND section NOT LIKE '%/%/%'").fetchone()[0]
        gate.unlink()
        with hub(repo,state) as api:
            # The v2 section name is discovered from the durable manifest via the
            # registered tool; the script selects it by schema after reading it.
            steps=[['case.record.read.v1',{'section':'reviewed/manifest','limit':64}],
                   ['case.record.read.v1',{'__dependency':True}]]
            for index in range(len(names)):
                plan=len(steps);evidence=plan+1
                steps += [['case.record.read.v1',{'__from':[1,'content','members',index,'reference']}],
                          ['case.record.read.v1',{'__from':[plan,'content','evidence',0]}],
                          ['artifact.read.v1',{'__from':[evidence,'content','artifact']}]]
            steps += [['artifact.read.v1',{'__from':[1,'content','artifact']}],
                      ['artifact.read.v1',{**wrong,'__denied':True}],
                      ['artifact.read.v1',{**refs['two'],'size':refs['two']['size']+1,'__denied':True}]]
            api('/invocations/reader-after',{'job':'reader-after','tool':'agent.provision.v1','input':{'role':ROLE,'instructions':encode(steps)}})
            deadline=time.monotonic()+15
            while api('/assignments/reader-after')['state']!='running':
                assert time.monotonic()<deadline;time.sleep(.02)
            gate.touch();settled=wait(api,'reader-after')
            assignment=api('/assignments/reader-after')
            calls=[api('/invocations/'+ident) for ident in assignment['calls']]
            assert settled['state']=='succeeded',(settled,assignment,calls)
            assert any(entry['reference'].get('section')==section for entry in calls[0]['result']['entries'])
            assert any(c.get('result',{}).get('content',{}).get('page_section_prefix')==section+'/page-' for c in calls if isinstance(c.get('result',{}).get('content'),dict))==large
            for n,member in enumerate(names):
                plan=next(c for c in calls if isinstance(c.get('result',{}).get('content'),dict) and c['result']['content'].get('issue')==member)
                assert plan['result']['content']['approved_plan']==members[n]['batch_acceptance']['plan']
                assert any(c.get('result',{}).get('reference')==refs[member] and c['result']['content']=='frozen bytes for '+member for c in calls)
            assert any(c.get('result',{}).get('reference')==recipe and c['result']['content']=='exact partial recipe' for c in calls)
            assert all(c['state']=='failed' for c in calls[-2:])
            assert api(endpoint,update)==upgraded
            denied(409,lambda:api('/invocations/reader-before',{'job':'reader-before','tool':'agent.provision.v1','input':{'role':ROLE,'instructions':encode(steps)}}))
        print(str(len(names))+' selected members: exact recovery, managed plan/evidence reads, recipe custody, restart, denial and replay passed.')
    finally:
        for key,value in previous.items():
            if value is None:os.environ.pop(key,None)
            else:os.environ[key]=value


if __name__=='__main__':
    with tempfile.TemporaryDirectory(prefix='utility-dependencies-') as folder:
        exercise(Path(folder)/'two-members')
        exercise(Path(folder)/'paged-members',large=True)
