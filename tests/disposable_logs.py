"""Registered guest log reads are bounded and cannot traverse the guest boundary."""
import os
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'flow'))
from disposable_tools import Broker, declarations


def exercise(root):
    (root/'logs').mkdir()
    (root/'logs/core.log').write_bytes(b''.join(json.dumps(record).encode()+b'\n' for record in [
        {'issue':'case-b','secret':'other-case'}, {'issue':'case-a','batch':'batch-other','secret':'other-batch'},
        {'case':'case-a','value':'project output'}, {'issue':'case-a','batch':'batch-a','value':'x'*9000}]))
    binding={'issue':'case-a','batch':'batch-a','hub':'guest-hub','target':{'fresh_target':root.name},'recipe':{'sha256':'recipe'}}
    requirements=[{'operation':'log','name':'core'}]
    broker=Broker(None,root,binding,requirements,None,{'core':(root,'logs/core.log')})
    request={'id':'read','operation':'log','name':'core','offset':0,'limit':4096}
    result=broker.execute('read',request)
    assert result['bytes']==4096 and result['binding']==binding and result['record_continues'] and not result['truncated']
    assert 'other-case' not in result['text'] and 'other-batch' not in result['text']
    assert 'project output' in result['text']
    assert broker.execute('read',{**request,'offset':(root/'logs/core.log').stat().st_size})['bytes']==0
    def denied(candidate, instance=broker):
        try:instance.execute('read',candidate)
        except (ValueError,OSError):pass
        else:raise AssertionError('unauthorized log read accepted')
    for patch in ({'limit':4097},{'limit':True},{'offset':-1},{'name':'service.token'},{'path':'logs/core.log'}):
        denied({**request,**patch})
    denied(request,Broker(None,root,binding,[],None,{'core':(root,'logs/core.log')}))
    for relative in ('../outside','/etc/passwd','logs/../service.token'):
        denied(request,Broker(None,root,binding,requirements,None,{'core':(root,relative)}))
    # Exercise fixed registration and guest-binding checks through the normal RPC.
    from unittest.mock import patch
    from vm_slot_guest import dispatch
    repo=root/'repository';(repo/'.ascin/logs').mkdir(parents=True)
    (repo/'.ascin/logs/shared-test-tool-opportunities.jsonl').write_text(json.dumps({'case':'case-a','value':'guest-only'})+'\n')
    (root/'host.json').write_text(json.dumps({'port':1234,'repository':str(repo)}))
    (root/'service.token').write_text('private')
    with patch('vm_slot_guest.Client') as client:
        client.return_value.call.return_value={'hub':'guest-hub'}
        declaration=[{'operation':'log','name':'shared-test-tool-opportunities'}]
        actual=dispatch(root,'batch-tool-step',[binding,declaration,'read',{**request,'name':'shared-test-tool-opportunities'}])
        assert 'guest-only' in actual['result']['text']
        (root/'logs/mediator-decisions.jsonl').write_bytes((root/'logs/core.log').read_bytes())
        mediator=dispatch(root,'batch-tool-step',[binding,[{'operation':'log','name':'mediator-decisions'}],'read',{**request,'name':'mediator-decisions'}])
        assert 'project output' in mediator['result']['text']
        assert 'other-case' not in mediator['result']['text']
        novel=repo/'.ascin/logs/new-project-check.jsonl'
        novel.write_text(json.dumps({'issue':'independent-job','value':'fresh-job-observation'})+'\n'+json.dumps({'issue':'case-a','value':'private-prior-case'})+'\n')
        independent={**binding,'issue':'independent-job'}
        reviewed=[{'operation':'log','root':'project','name':'new-project-check'}]
        operation={**request,'root':'project','name':'new-project-check'}
        fresh=dispatch(root,'batch-tool-step',[independent,reviewed,'fresh-read',operation])
        assert 'fresh-job-observation' in fresh['result']['text'] and 'private-prior-case' not in fresh['result']['text']
        for changed in ({**operation,'root':'launcher'},{**operation,'name':'../service.token'},{**operation,'root':'other'}):
            try:dispatch(root,'batch-tool-step',[independent,reviewed,'denied',changed])
            except ValueError:pass
            else:raise AssertionError('unreviewed root or name accepted')

        try:dispatch(root,'batch-tool-step',[{**binding,'hub':'wrong'},declaration,'read',request])
        except ValueError:pass
        else:raise AssertionError('cross guest log read accepted')
    # Lossless multi-page UTF-8, exact filters and hidden records across pages.
    log=root/'logs/core.log'
    selected={'issue':'case-a','batch':'batch-a','event':'reported','role':'mediator.v1','assignment':'assigned','message':'é雪🙂'*1200}
    expected=json.dumps(selected,ensure_ascii=False).encode()+b'\n'
    hidden=json.dumps({'issue':'case-b','event':'reported','secret':'hidden'}).encode()+b'\n'
    filtered=json.dumps({**selected,'event':'ignored','message':'filtered'}).encode()+b'\n'
    log.write_bytes(hidden+expected+hidden+filtered+expected)
    filters={'event':'reported','role':'mediator.v1','assignment':'assigned'}
    page_request={**request,'limit':401,'filters':filters}
    collected=[]
    for _ in range(96):
        page=broker.execute('read',page_request)
        collected.append(page['text'])
        if page['eof']:break
        page_request={**page_request,'offset':page['next_offset'],'cursor':page['next_cursor']}
    else:raise AssertionError('pagination exceeded operation budget')
    assert ''.join(collected).encode()==expected+expected
    assert 'hidden' not in ''.join(collected) and 'filtered' not in ''.join(collected)
    changed={**page_request,'filters':{'event':'ignored'}}
    denied(changed)
    # A replaced inode or a truncation invalidates continuation, then a fresh
    # offset-zero request explicitly starts a new observation.
    old=broker.execute('read',{**request,'limit':401})
    continuation={**request,'offset':old['next_offset'],'cursor':old['next_cursor']}
    log.rename(root/'logs/rotated.log');log.write_bytes(expected)
    denied(continuation)
    assert broker.execute('read',request)['text']
    new=broker.execute('read',request)
    log.write_bytes(b'')
    denied({**request,'offset':new['next_offset'],'cursor':new['next_cursor']})
    (root/'logs/rotated.log').unlink()
    # Incomplete append is not consumed until its newline appears.
    log=root/'logs/core.log'
    log.write_bytes(b'{"issue":"case-a","message":"pending"}')
    pending=broker.execute('read',request)
    assert pending['next_offset']==0 and not pending['eof']
    with log.open('ab') as writer:writer.write(b'\n')
    assert 'pending' in broker.execute('read',request)['text']
    log.write_bytes(b'x'*65537)
    denied(request)
    log.unlink()
    outside=root.parent/'secret';outside.write_text('private')
    (root/'logs/core.log').symlink_to(outside)
    denied(request)
    (root/'logs/core.log').unlink()
    os.link(outside,root/'logs/core.log');denied(request)
    (root/'logs/core.log').unlink()
    os.mkfifo(root/'logs/core.log');denied(request)
    (root/'logs/core.log').unlink();(root/'logs/mediator-decisions.jsonl').unlink();(root/'logs').rmdir()
    (root/'logs').symlink_to(root.parent,target_is_directory=True)
    denied(request)
    print('Guest log bounds, reviewed names, binding, traversal, symlink, hardlink and FIFO checks passed.')

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as directory:
        guest=Path(directory)/'guest';guest.mkdir();exercise(guest)
