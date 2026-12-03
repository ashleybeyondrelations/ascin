"""An unlinked serving Core must provision workers from its original executable image."""
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from git_pin import HUB, PROJECT


def exercise(root, expect_missing=False):
    binary=root/'serving-core'
    shutil.copy2(HUB,binary)
    provider=root/'offline-provider'
    provider.write_text('#!'+sys.executable+'\n'+(PROJECT/'tests/fake_codex.py').read_text())
    provider.chmod(0o700)
    repo=root/'source';repo.mkdir()
    (repo/'README.md').write_text('before\n')
    def git(*args):return subprocess.check_output(['git','-C',repo,*args],text=True,stderr=subprocess.DEVNULL).strip()
    git('init','-qb','main');git('add','.')
    git('-c','user.name=Fixture','-c','user.email=test@localhost','commit','-qm','isolated initial pin')
    token=secrets.token_hex(32)
    environment={key:value for key,value in os.environ.items() if not key.startswith('ASCIN_')}
    environment.update(ASCIN_PORT='0',ASCIN_TOKEN=token,ASCIN_CODEX_BIN=str(provider))
    with subprocess.Popen([binary,repo,root/'state'],stdout=subprocess.PIPE,text=True,env=environment) as server:
        try:
            url=server.stdout.readline().strip()
            assert url.startswith('http://127.0.0.1:'),url
            def api(path,body=None):
                request=Request(url+path,method='GET' if body is None else 'PUT',
                    headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'},
                    data=None if body is None else json.dumps(body).encode())
                with urlopen(request,timeout=5) as result:return json.load(result)
            api('/jobs/assignment-job',{'receiver':'ascin.coordination','job_type':'ascin.maintenance.v3'})
            # Model an ordinary atomic installed-binary replacement. The new pathname
            # cannot run Core; successful provisioning must use the old serving image.
            replacement=root/'replacement'
            shutil.copy2('/bin/false',replacement)
            replacement.replace(binary)
            executable=os.readlink('/proc/'+str(server.pid)+'/exe')
            assert executable==str(binary)+' (deleted)',executable
            body={'job':'assignment-job','tool':'agent.provision.v1','input':{
                'role':'maintainer.v1','instructions':'Inspect README.md and propose the requested change.'}}
            receipt=api('/invocations/old-image-assignment',body)
            deadline=time.monotonic()+15
            while receipt['state'] in ('queued','running') and time.monotonic()<deadline:
                time.sleep(.03);receipt=api('/invocations/old-image-assignment')
            if expect_missing:
                assert receipt['state']=='failed' and 'No such file or directory' in receipt['detail'],receipt
                print('Reproduced ENOENT at self-reexec path:',executable)
                assert (root/'state/logs/call-old-image-assignment.log').read_bytes()==b''
                return
            assert receipt['state']=='succeeded',(receipt,(root/'state/logs/call-old-image-assignment.log').read_text(errors='replace'))
            candidate=receipt['result']['commit']
            assert git('show',candidate+':README.md')=='after'
            assert git('show','main:README.md')=='before'
            children=api('/assignments/old-image-assignment')['calls']
            assert len(children)==2,children
            assert api('/invocations/old-image-assignment',body)==receipt
            assert api('/assignments/old-image-assignment')['calls']==children
            assert os.readlink('/proc/'+str(server.pid)+'/exe')==executable
            print('Unlinked serving image provisioned its normal provider and two scoped tools; replay reused the same assignment and receipts.')
        finally:
            server.terminate();server.wait(timeout=10)


if __name__=='__main__':
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory),expect_missing='--expect-missing-self' in sys.argv)
