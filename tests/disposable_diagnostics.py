"""Reviewed diagnostic opt-in restarts a real private guest Core, preserving settings."""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'flow'))
sys.path.append(str(Path(__file__).resolve().parent))
from ascin_flow import Client
from git_pin import HUB, fixture_repository
from vm_slot_guest import dispatch


def exercise(root):
    repo=fixture_repository(root/'repo')
    host=root/'guest';host.mkdir()
    token=secrets.token_hex(32)
    (host/'service.token').write_text(token)
    with socket.socket() as listener:
        listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
    (host/'host.json').write_text(json.dumps({'port':port,'repository':str(repo),'unit':'private-guest.service'}))
    process=None
    def restart():
        nonlocal process
        if process is not None:
            process.terminate();process.wait(timeout=10)
        env=dict(os.environ,ASCIN_HOST_ROOT=str(host),ASCIN_TOKEN=token,ASCIN_PORT=str(port))
        process=subprocess.Popen([HUB,repo,host/'state'],stdout=subprocess.PIPE,text=True,env=env)
        assert process.stdout.readline().strip()==f'http://127.0.0.1:{port}'
    try:
        restart()
        api=Client(f'http://127.0.0.1:{port}',token)
        initial=api.call('GET','/runtime-settings')['settings']
        original_exists=(host/'runtime-settings.json').exists()
        original=json.loads((host/'runtime-settings.json').read_text()) if original_exists else initial
        assert not initial['shared_test_tool_opportunities'] and not initial['mediator_decision_logging']
        binding={'issue':'case-a','batch':'batch-a','hub':api.call('GET','/hub')['hub'],
                 'target':{'fresh_target':host.name},'recipe':{'sha256':'reviewed'}}
        requirements=[{'operation':'diagnostics','name':name} for name in ('shared_test_tool_opportunities','mediator_decision_logging')]
        with patch.dict(os.environ,{'ASCIN_DISPOSABLE_RUNTIME':'container'}),patch('vm_slot_guest.container_service') as service:
            service.return_value.restart.side_effect=restart
            for requirement in requirements:
                request={'id':'enable',**requirement}
                result=dispatch(host,'batch-tool-step',[binding,requirements,'enable',request])
                assert result['result']['enabled']
            assert service.return_value.restart.call_count==2
            dispatch(host,'batch-tool-step',[binding,requirements,'enable',request])
            assert service.return_value.restart.call_count==2
            try:dispatch(host,'batch-tool-step',[binding,[],'denied',request])
            except ValueError:pass
            else:raise AssertionError('undeclared opt-in accepted')
        settings=api.call('GET','/runtime-settings')['settings']
        assert settings=={**initial,'shared_test_tool_opportunities':True,'mediator_decision_logging':True}
        before=json.loads((host/'diagnostic-settings-before.json').read_text())
        assert before=={'settings_file_existed':original_exists,'settings':original}
        assert not (repo/'runtime-settings.json').exists()
        assert not (root/'runtime-settings.json').exists()
    finally:
        if process is not None:process.terminate();process.wait(timeout=10)
    print('Real guest Core loaded both reviewed diagnostic opt-ins, preserved prior settings and replayed without restart.')

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as directory:exercise(Path(directory))
