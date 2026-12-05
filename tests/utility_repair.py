"""Repair existing utility source while old and new signed IDs remain callable."""
from contextlib import closing
import difflib
import hashlib
import json
import sqlite3
import tempfile
import time
from pathlib import Path
from utility_enrollment_integration import utility_fixture
from git_pin import hub
from utility_enrollment import Enrollment
import disposable_tools


def exercise(root):
    manifest = json.loads((Path(__file__).resolve().parents[1]/
        'utilities/utility.match-observation.v1/definition.json').read_text())
    manifest['disposable'] = {'entry':'utilities/utility.match-observation.v1/program.py',
                              'requirements':[{'operation':'restart'}]}
    with utility_fixture(root, manifest=manifest, program='print("reviewed program fixture")\n') as f:
        def settle():
            deadline = time.monotonic()+30
            while time.monotonic()<deadline:
                result = f.enrollment.advance(f.child)
                if result: return result
                time.sleep(.03)
            raise AssertionError('utility enrollment timed out')
        original = settle()
        old_catalog = f.manager.call('GET', '/resolve/batch-utilities')
        assert 'entry' not in old_catalog[f.tool]  # preserve older recipe digests
        main_before = f.git('rev-parse', 'main')
        assert main_before != original['commit']
        assert not (root/'repo'/f'utilities/{f.tool}').exists()
        old = f.tool
        new = 'utility.match-observation.v2'
        job = 'utility-repair-source'
        child = 'utility-repair-child'
        dependency = {'case':child,'repairs':old,'previous_implementation':original}
        with closing(sqlite3.connect(f.state/'coordination.sqlite')) as db, db:
            proof = json.loads(db.execute("SELECT proof FROM production_batches WHERE id='waiting-batch'").fetchone()[0])
            proof['utility_requests'][new] = dependency
            db.execute("UPDATE production_batches SET proof=? WHERE id='waiting-batch'", (json.dumps(proof),))
        # Admit the real managed child and open its ordinary Scoper occurrence.
        # The role job must inherit the enrolled utility candidate, even though
        # main has never contained the utility source directory.
        f.api('/invocations/'+child, {'job':'utility-member-intake','tool':'flow.start.v1',
              'input':{'request':'Repair the enrolled utility in its existing directory'}})
        deadline=time.monotonic()+15
        while f.api('/invocations/'+child)['state'] != 'succeeded':
            assert time.monotonic()<deadline
            f.scheduler.receive();time.sleep(.03)
        f.flow.call('PUT','/occurrences/repair-source-scope', {
            'issue':child,'definition':'a'*64,'worker':'flow-scoper',
            'role':'scoper.flow.v1','instructions':'Inspect the enrolled utility source for repair'})
        job = 'work-repair-source-scope'
        opened = f.api('/jobs/'+job)
        assert opened['source_commits']['coordination-source']==original['commit']
        assert opened['candidate']==f.checked['id']
        def invoke(ident, tool, inputs):
            result = f.api('/invocations/'+ident, {'job':job,'tool':tool,'input':inputs})
            deadline = time.monotonic()+30
            while result['state'] in ('queued','running') and time.monotonic()<deadline:
                time.sleep(.03); result=f.api('/invocations/'+ident)
            assert result['state']=='succeeded', result
            return result
        def artifact(ident, text):
            return invoke(ident, 'artifact.put.v1', {'content':text,'sha256':hashlib.sha256(text.encode()).hexdigest()})['result']
        relative = f'utilities/{old}/definition.json'
        before = f.git('show', original['commit']+':'+relative)+'\n'
        manifest = json.loads(before)
        manifest['definition']['id'] = new
        manifest['definition']['description'] += ' Repaired immutable version.'
        after = json.dumps(manifest, indent=2)+'\n'
        patch = ''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='a/'+relative,tofile='b/'+relative))
        entry = f'utilities/{old}/entry.py'
        original_entry = f.git('show', original['commit']+':'+entry)+'\n'
        repaired_entry = original_entry.replace('values["left"] == values["right"]', 'values["left"].casefold() == values["right"].casefold()')
        assert repaired_entry != original_entry
        patch += ''.join(difflib.unified_diff(original_entry.splitlines(True),repaired_entry.splitlines(True),fromfile='a/'+entry,tofile='b/'+entry))
        regression = artifact('repair-regression', "import json,subprocess,sys\nr=subprocess.run([sys.executable,'utilities/utility.match-observation.v1/entry.py'],input=json.dumps({'input':{'left':'A','right':'a'}}),text=True,capture_output=True,check=True)\nassert json.loads(r.stdout)=={'matches':True}\n")
        authored = artifact('repair-patch', patch)
        checked = invoke('repair-reviewed', 'case.check.v1', {'patch':authored,'regression':regression})
        assert checked['result']['passed'], checked
        assert checked['result']['base']==original['commit']
        assert f.git('rev-parse','main')==main_before
        with closing(sqlite3.connect(f.state/'coordination.sqlite')) as db, db:
            db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('repair-report','case.report.v1','succeeded',?,'{}',?)",(job,json.dumps({'outcome':'passed','evidence':[checked['id']]})))
            for ident,role,worker,parent,report in [('repair-tester','tester.flow.v1','repair-test-worker','repair-source-scope',None),('repair-coder','coder.flow.v1','repair-code-worker','repair-tester',None),('repair-reviewer','reviewer.flow.v1','repair-review-worker','repair-coder','repair-report')]:
                db.execute('INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,?)',(ident,child,parent,'fixture-definition','fixture-dispatcher',worker,json.dumps({'role':role}),report))
            for assignment, receipt in [('repair-tester',regression['invocation']),('repair-coder',authored['invocation']),('repair-reviewer',checked['id'])]:
                db.execute('INSERT INTO assignment_calls(assignment,invocation) VALUES(?,?)',(assignment,receipt))
        f.child = child
        repaired = settle()
        assert repaired != original
        assert f.enrollment.advance(child)==repaired  # durable replay
        catalog = f.manager.call('GET','/resolve/batch-utilities')
        assert catalog[old] == old_catalog[old]
        assert catalog[new]['implementation']==repaired
        for tool in (old,new):
            loaded=disposable_tools.load(root/'repo',tool,catalog[tool])
            assert loaded['disposable']['entry']==f'utilities/{old}/program.py'
            assert disposable_tools.source(root/'repo',loaded)=='print("reviewed program fixture")\n'
        # Fresh invocations through both consumer roles resolve the same source
        # directory at their own signed immutable commits.
        for index, tool in enumerate((old,new)):
            consumer = 'repair-consumer-'+str(index)
            f.api('/jobs/'+consumer, {'receiver':'ascin.coordination','job_type':'use.'+tool})
            result = f.api('/invocations/repair-use-'+str(index), {'job':consumer,'tool':tool,'input':{'left':'Saved','right':'saved'}})
            deadline=time.monotonic()+15
            while result['state'] in ('queued','running') and time.monotonic()<deadline:
                time.sleep(.03);result=f.api('/invocations/repair-use-'+str(index))
            assert result['state']=='succeeded',result
            assert result['result']=={'matches':tool==new},result
            expected = original if tool==old else repaired
            assert result['implementation']=={key:expected[key] for key in ('revision','commit')}


    # Recreate Core over the same durable database and recreate Flow enrollment.
    # Both bindings survive, and enrollment observes the exact reviewed revision.
    with hub(root/'repo', root/'state') as restarted:
        class Manager:
            def call(self, method, path, body=None):
                return restarted(path, body if method=='PUT' else None)
        replay = Enrollment(Manager(), None, root/'signer.pem')
        assert replay.advance(child)==repaired
        catalog = restarted('/resolve/batch-utilities')
        assert catalog[old]['implementation']==original
        assert catalog[new]['implementation']==repaired
        for index, tool in enumerate((old,new)):
            result = restarted('/invocations/restarted-repair-use-'+str(index),
                {'job':'repair-consumer-'+str(index),'tool':tool,'input':{'left':'Saved','right':'saved'}})
            deadline=time.monotonic()+15
            while result['state'] in ('queued','running') and time.monotonic()<deadline:
                time.sleep(.03);result=restarted('/invocations/restarted-repair-use-'+str(index))
            assert result['state']=='succeeded',result
            assert result['result']=={'matches':tool==new},result
            expected=original if tool==old else repaired
            assert result['implementation']=={key:expected[key] for key in ('revision','commit')}


if __name__=='__main__':
    with tempfile.TemporaryDirectory(prefix='ascin-utility-repair-') as folder:
        exercise(Path(folder))
    print('PASS: same-directory repair, independent review, signed side-by-side activation, replay and fresh old/new invocations')
