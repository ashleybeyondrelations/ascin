"""Validate an exact staged Apply executable against independent input and expected Git bytes."""
import json
from pathlib import Path
import subprocess
import sys


def git(repo,*args):
    return subprocess.check_output(["git","-C",repo,*args],text=True).strip()


case=json.load(sys.stdin)
repository=Path("base").resolve()
work=Path("edit").resolve()
repository.mkdir()
git(repository,"init","-qb","main")
(repository/"document.txt").write_bytes(case["before"].encode())
git(repository,"add","document.txt")
git(repository,"-c","user.name=Fixture","-c","user.email=test@example.invalid","commit","-qm","input")
base=git(repository,"rev-parse","HEAD")
subprocess.run(["git","clone","-q","--no-local",repository,work],check=True)
payload={"repository":str(repository),"commit":base,"input":{"base":base,"patch":case["patch"]}}
process=subprocess.run([sys.argv[1],"source-tool","apply"],cwd=work,input=json.dumps(payload),text=True,capture_output=True,timeout=15)
if process.returncode: raise ValueError(process.stderr[-1024:])
result=json.loads(process.stdout)
content=subprocess.check_output(["git","-C",repository,"show",result["commit"]+":document.txt"])
if content!=case["expected"].encode():raise ValueError("candidate produced different document bytes")
print(json.dumps({"base":base,"commit":result["commit"],"bytes":len(content)}))
