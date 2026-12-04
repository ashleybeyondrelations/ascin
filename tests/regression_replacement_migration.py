"""Schema43 upgrade keeps exact saved calls and permits only two contract extensions."""
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import sys
import unittest
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from migration_snapshot import _CATEGORIES, verify_continuity

compact=lambda value:json.dumps(value,separators=(',',':'),ensure_ascii=False)
def object_schema(fields,required):
    return {'type':'object','properties':dict(sorted(fields.items())),'required':required,'additionalProperties':False}

class Upgrade(unittest.TestCase):
    def fixture(self):
        db=sqlite3.connect(':memory:')
        db.row_factory=sqlite3.Row
        self.addCleanup(db.close)
        db.executescript('CREATE TABLE tools(id TEXT PRIMARY KEY,definition TEXT NOT NULL);'
                         'CREATE TABLE receiver_operations(receiver TEXT,tool TEXT);'
                         'CREATE TABLE calls(id TEXT PRIMARY KEY,tool TEXT,state TEXT,input TEXT,result TEXT);'
                         'PRAGMA user_version=43;')
        route=next(t for t in json.loads((ROOT/'tools.json').read_text()) if t['id']=='case.route.v1')
        route['input_schema']=json.loads(json.dumps(route['input_schema'],sort_keys=True))
        del route['input_schema']['properties']['regression_replacement']
        callback={'id':'flow.owner-scope-notice.v1','description':'Post the opted-in owner scope question in the originating app thread',
                  'program':'@receiver','args':[],'protocol':'receiver-json.v1','input_schema':{'type':'object'},
                  'output_schema':object_schema({key:{'type':'string'} for key in ('thread','notice','follow_up')},['thread','notice','follow_up'])}
        db.executemany('INSERT INTO tools VALUES(?,?)',[(t['id'],compact(t)) for t in (route,callback)])
        db.execute("INSERT INTO receiver_operations VALUES('flow-thread-relay','flow.owner-scope-notice.v1')")
        db.execute("INSERT INTO calls VALUES('saved-route','case.route.v1','succeeded',?,?)",(compact({'revision':3,'steps':[]}),compact({'assignment':'retained','proposal':{'revision':3}})))
        db.execute("INSERT INTO calls VALUES('queued-notice','flow.owner-scope-notice.v1','queued',?,NULL)",(compact({'notice':'saved-notice'}),))
        return db

    def snapshot(self,db):
        records={name:[] for name,*_ in _CATEGORIES}
        for table in ('tools','receiver_operations','calls'):
            records[table]=[dict(row) for row in db.execute('SELECT * FROM '+table)]
        return {'schema_version':db.execute('PRAGMA user_version').fetchone()[0],'records':records,
                'repository_pins':[],'retained_git_commits':[],'artifact_sha256s':[]}

    def test_exact_seed_and_callback_upgrade_preserve_calls_and_restart(self):
        db=self.fixture()
        before=self.snapshot(db)
        sql=(ROOT/'src/regression_replacements.sql').read_text()
        db.executescript(sql)
        after=self.snapshot(db)
        self.assertEqual(after['schema_version'],44)
        self.assertEqual(before['records']['calls'],after['records']['calls'])
        verify_continuity(before,after)
        migrated=json.loads(db.execute("SELECT definition FROM tools WHERE id='case.route.v1'").fetchone()[0])
        seed=next(t for t in json.loads((ROOT/'tools.json').read_text()) if t['id']=='case.route.v1')
        self.assertEqual(migrated,seed)
        callback=json.loads(db.execute("SELECT definition FROM tools WHERE id='flow.owner-scope-notice.v1'").fetchone()[0])
        self.assertEqual(callback['output_schema']['required'],['thread','notice'])
        self.assertEqual(callback['output_schema']['properties']['processing'],{'type':'string'})
        db.executescript(sql)
        self.assertEqual(self.snapshot(db),after)
        for field in ('required','properties'):
            tampered=deepcopy(after)
            definition=json.loads(tampered['records']['tools'][0]['definition'])
            definition['input_schema'][field]={} if field=='properties' else []
            tampered['records']['tools'][0]['definition']=compact(definition)
            with self.assertRaises(ValueError): verify_continuity(before,tampered)

    def test_custom_schema_is_not_overwritten(self):
        db=self.fixture()
        db.execute("UPDATE tools SET definition=json_set(definition,'$.input_schema.required',json('[]')) WHERE id='case.route.v1'")
        before=self.snapshot(db)
        db.executescript((ROOT/'src/regression_replacements.sql').read_text())
        after=self.snapshot(db)
        self.assertEqual(before['records']['tools'][0],after['records']['tools'][0])
        verify_continuity(before,after)

if __name__=='__main__': unittest.main(verbosity=2)
