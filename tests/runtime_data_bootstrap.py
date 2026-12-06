"""Installed source pins, immutable helper bytes and automatic utility upgrades."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(PROJECT/"host"))
from runtime_data_bootstrap import RuntimeBootstrap, digest, durable
from install_data_maintenance import install

ENTRY = '''import argparse,json,sys
from pathlib import Path
cli=argparse.ArgumentParser()
cli.add_argument("host")
cli.add_argument("--source")
cli.add_argument("--runtime-source")
cli.add_argument("--backup-root")
cli.add_argument("--writer",action="append",default=[])
cli.add_argument("--automatic",action="store_true")
cli.add_argument("--apply",action="store_true")
args=cli.parse_args()
sys.path.insert(0,str(Path(args.runtime_source)/"src"))
import helper
print(json.dumps({"value":helper.VALUE,"source":args.source,"runtime_source":args.runtime_source,"backup_root":args.backup_root,"writers":args.writer}))
'''


class BootstrapTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.repo,self.host = self.root/"repository",self.root/"host"
        self.repo.mkdir(); self.host.mkdir(mode=0o700)
        for name in ("host","flow","src"):
            (self.repo/name).mkdir()
        (self.repo/"host/runtime-data-contract.json").write_bytes((PROJECT/"host/runtime-data-contract.json").read_bytes())
        (self.repo/"host/runtime_data_bootstrap.py").write_bytes((PROJECT/"host/runtime_data_bootstrap.py").read_bytes())
        (self.repo/"flow/job_retirement.py").write_text(ENTRY)
        (self.repo/"src/helper.py").write_text('VALUE="first"\n')
        self.git("init","-q","--initial-branch=main")
        self.first = self.commit()
        (self.host/"keys").mkdir(mode=0o700)
        (self.host/"releases").mkdir(mode=0o700)
        (self.host/"artifacts").mkdir(mode=0o700)
        subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",self.host/"keys/approval.pem"],check=True,capture_output=True)
        (self.host/"keys/approval.pem").chmod(0o600)
        subprocess.run(["openssl","pkey","-in",self.host/"keys/approval.pem","-pubout","-out",self.host/"approval.pub"],check=True,capture_output=True)
        durable(self.host/"host.json",{"host_id":"fixture-host","hub_id":"fixture-hub","repository":str(self.repo)})
        self.select(self.first,1)
        (self.host/"runtime-data").mkdir(mode=0o700)
        durable(self.host/"runtime-data/policy.json",{"version":1,"host":str(self.host),"repository":str(self.repo),
            "writers":["fixture-flow.service"],"backup_root":str(self.repo/".ascin/job-backups")})

    def tearDown(self):
        self.temporary.cleanup()

    def git(self,*args):
        return subprocess.check_output(["git","-C",str(self.repo),*args],stderr=subprocess.PIPE).decode().strip()

    def commit(self):
        self.git("add",".")
        self.git("-c","user.name=Fixture","-c","user.email=fixture@localhost","-c","commit.gpgsign=false","commit","-qm","source")
        return self.git("rev-parse","HEAD")

    def select(self,commit,generation,schema=48):
        artifact = b"fixture-core-"+str(generation).encode()
        import hashlib
        sha = hashlib.sha256(artifact).hexdigest()
        if not (self.host/"artifacts"/sha).exists():
            (self.host/"artifacts"/sha).write_bytes(artifact)
        (self.host/"artifacts"/sha).chmod(0o500)
        manifest={"version":1,"target":"linux-x86_64","schema_version":schema,"artifact_sha256":sha,
                  "source":{"repository":str(self.repo),"commit":commit}}
        manifest_sha=digest(manifest)
        release="release-"+str(generation)
        record={"release_id":release,"manifest":manifest,"validations":[{"state":"succeeded","evidence":{
            "manifest_sha256":manifest_sha,"artifact_sha256":sha}}]}
        evidence_sha=digest(record)
        durable(self.host/"releases"/(evidence_sha+".json"),record)
        selected={"host_id":"fixture-host","generation":generation,"release_id":release,"manifest_sha256":manifest_sha,
            "release_evidence_sha256":evidence_sha,"artifact_sha256":sha,"schema_version":schema,"dataset_id":"fixture"}
        durable(self.host/"journal.json",{"version":1,"hub_id":"fixture-hub","selected":selected,"pending":None,
            "transactions":{release:{"phase":"confirmed","target":selected}}})

    def test_selected_release_pin_ignores_mutable_checkout_and_executes_verified_helpers(self):
        bootstrap=RuntimeBootstrap(self.host)
        runtime,selection=bootstrap.stage()
        self.assertEqual(selection["source_commit"],self.first)
        self.assertEqual(subprocess.check_output(["git","-C",runtime,"status","--porcelain"]).decode(),"")
        (self.repo/"src/helper.py").write_text('VALUE="unreviewed-checkout"\n')
        command,_=bootstrap.command("--automatic")
        result=json.loads(subprocess.check_output(command))
        self.assertEqual(result["value"],"first")
        self.assertEqual(result["source"],str(self.repo))
        self.assertNotEqual(result["runtime_source"],str(self.repo))
        self.assertEqual(result["backup_root"],str(self.repo/".ascin/job-backups"))
        self.assertEqual(result["writers"],["fixture-flow.service"])

    def test_tampered_or_extra_helper_is_rejected_before_execution(self):
        bootstrap=RuntimeBootstrap(self.host)
        runtime,_=bootstrap.stage()
        helper=runtime/"src/helper.py"
        helper.chmod(0o600); helper.write_text('VALUE="tampered"\n'); helper.chmod(0o400)
        with self.assertRaisesRegex(ValueError,"signed package"):
            bootstrap.command("--automatic")

    def test_owned_utilities_and_compatibility_imports_survive_source_staging(self):
        utilities = self.repo/"utilities/ascin_rehearsal"
        shutil.copytree(PROJECT/"utilities/ascin_rehearsal", utilities,
                        ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copy2(PROJECT/"src/release_podman_check.py", self.repo/"src/release_podman_check.py")
        shutil.copy2(PROJECT/"flow/utility_runtime.py", self.repo/"flow/utility_runtime.py")
        shutil.copy2(PROJECT/"flow/container_isolation.py", self.repo/"flow/container_isolation.py")
        self.select(self.commit(), 2, schema=49)
        bootstrap = RuntimeBootstrap(self.host)
        runtime, _ = bootstrap.stage()
        subprocess.run([sys.executable, "-IB", "-c",
            'import sys;sys.path[:0]=sys.argv[1:];import release_podman_check,container_isolation;'
            'assert release_podman_check.__name__=="ascin_rehearsal.release_podman_check";'
            'assert container_isolation.__name__=="ascin_rehearsal.container_isolation"',
            str(runtime/"src"), str(runtime/"flow")], check=True)
        self.assertEqual(self.git("-C", str(runtime), "status", "--porcelain"), "")
        utility = runtime/"utilities/ascin_rehearsal/release_podman_check.py"
        utility.chmod(0o600)
        utility.write_text("# tampered utility\n")
        utility.chmod(0o400)
        with self.assertRaisesRegex(ValueError, "signed package"):
            bootstrap.command("--automatic")

    def test_owned_utility_symlinks_are_still_rejected(self):
        utility = self.repo/"utilities/ascin_rehearsal/escape.py"
        utility.parent.mkdir(parents=True)
        utility.symlink_to("../../../src/helper.py")
        self.select(self.commit(), 2)
        with self.assertRaisesRegex(ValueError, "symlink"):
            RuntimeBootstrap(self.host).stage()

    def test_future_selected_source_stages_automatically_and_bounds_code_versions(self):
        bootstrap=RuntimeBootstrap(self.host)
        bootstrap.stage()
        commits=[self.first]
        for number in (2,3):
            (self.repo/"src/helper.py").write_text('VALUE="version-'+str(number)+'"\n')
            commit=self.commit(); commits.append(commit)
            self.select(commit,number,schema=49)
            command,_=bootstrap.command("--automatic")
            self.assertEqual(json.loads(subprocess.check_output(command))["value"],"version-"+str(number))
        self.assertEqual({path.name for path in bootstrap.versions.iterdir()},set(commits[-2:]))

    def test_mismatched_selected_evidence_or_old_schema_never_stages(self):
        self.select(self.first,1,schema=47)
        with self.assertRaisesRegex(ValueError,"schema48"):
            RuntimeBootstrap(self.host).stage()
        self.select(self.first,1)
        journal=json.loads((self.host/"journal.json").read_text())
        journal["selected"]["manifest_sha256"]="0"*64
        durable(self.host/"journal.json",journal)
        with self.assertRaisesRegex(ValueError,"confirmed|evidence"):
            RuntimeBootstrap(self.host).stage()

    def test_old_running_utility_keeps_code_until_its_lease_exits(self):
        bootstrap=RuntimeBootstrap(self.host)
        first,_=bootstrap.stage(acquire_lease=True)
        try:
            for number in (2,3):
                (self.repo/"src/helper.py").write_text('VALUE="lease-version-'+str(number)+'"\n')
                self.select(self.commit(),number)
                RuntimeBootstrap(self.host).stage()
            self.assertTrue(first.exists())
        finally:
            os.close(bootstrap.lease_fd)
        RuntimeBootstrap(self.host).stage()
        self.assertFalse(first.exists())

    def test_installer_uses_git_object_bootstrap_and_stable_host_unit(self):
        (self.repo/"host/runtime_data_bootstrap.py").write_text('raise RuntimeError("mutable checkout bootstrap executed")\n')
        result=install(self.host,self.repo,["fixture-flow.service"],units=self.root/"units",enable=False)
        unit=(self.root/"units"/(result["timer"].removesuffix(".timer")+".service")).read_text()
        self.assertIn(str(self.host/"runtime-data/bootstrap.py"),unit)
        self.assertNotIn(str(self.repo/"flow/job_retirement.py"),unit)
        output=json.loads(subprocess.check_output([sys.executable,"-B","-s","-E",result["bootstrap"],self.host,"--automatic"]))
        self.assertEqual(output["value"],"first")
        policy=self.host/"runtime-data/policy.json"
        retained=json.loads(policy.read_text())
        retained["backup_root"]=str(self.root/"external-backups")
        policy.write_text(json.dumps(retained))
        install(self.host,self.repo,["fixture-flow.service"],units=self.root/"units",enable=False)
        self.assertEqual(json.loads(policy.read_text())["backup_root"],retained["backup_root"])
        override=self.root/"explicit-backups"
        install(self.host,self.repo,["fixture-flow.service"],backup_root=override,units=self.root/"units",enable=False)
        self.assertEqual(json.loads(policy.read_text())["backup_root"],str(override))


if __name__=="__main__":
    unittest.main()
