"""Offline verifier for saved IBD auto-recovery experiments. No node operations."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import json, sys, re, tomllib, itertools, datetime, hashlib
root=Path(__file__).resolve().parent
def cases(modes):
    def seconds(line):return datetime.datetime.fromisoformat(line[:23]+'+00:00').timestamp()
    def session(line):return int(re.search(r'SessionId\((\d+)\)',line)[1])
    for mode in modes:
        for src,dst in [('A','B'),('B','A'),('A','A'),('B','B')]:
            d,=root.glob(f'{src}-{dst}-{mode}-30*')
            assert (d/'test.py').read_bytes()==(root/'ibd.py').read_bytes()
            rows=[json.loads(s) for s in (d/'results.jsonl').read_text().splitlines()]
            state={v['step']:v for v in rows}
            plan=state['plan']
            assert (src,dst,mode)==(plan['source'],plan['receiver'],plan['mode'])
            initial,ready,end=map(state.get,('both_ibd','ready','conclusion'))
            cfgs={role:tomllib.loads((d/role/'ckb.toml').read_text()) for role in ('source','sink')}
            starts=[x for x in rows if x['step']=='start']
            assert [v['role'] for v in starts]==['source','sink'] and starts[0]['id']!=starts[1]['id']
            for version,role,offset,r in zip((src,dst),('source','sink'),(0,10),starts):
                assert r['label']==version and bool(r['version']) and r['chain']=='ckb_dev'
                net=cfgs[role]['network'];port=plan['port']+offset
                assert cfgs[role]['rpc']['listen_address']==f'127.0.0.1:{port}'
                assert net['listen_addresses']==[f'/ip4/127.0.0.1/tcp/{port+1}']
                assert net['connect_outbound_interval_secs']==15 and not net['bootnodes'] and not net['dns_seeds']
                assert net['max_outbound_peers']==int(role=='sink' and mode=='ordinary')
                if role=='sink' and mode=='whitelist':
                    assert net['whitelist_only'] and len(net['whitelist_peers'])==1 and net['whitelist_peers'][0].endswith(starts[0]['id'])
                else:assert not net.get('whitelist_only') and not net.get('whitelist_peers')
            assert sum(x['step']=='initial_add' for x in rows)==int(mode=='ordinary')
            assert [r['pid'] for r in rows if r['step']=='stop' and r['returncode']==0]==[s['pid'] for s in starts[::-1]]
            assert all(v.get('bans',[0,0])==[0,0] for v in rows)
            hashes=json.loads((d/'source.json').read_text())
            assert len(hashes)==2049
            assert initial['pibd'] and initial['qibd'] and initial['ptip']==[1024,hashes[1024]] and initial['qtip']==[0,hashes[0]]
            assert ready['qibd'] and not ready['pibd'] and ready['ptip']==[2048,hashes[-1]] and ready['qtip']==[0,hashes[0]]
            assert bool(initial['qp'])==bool(ready['qp'])==(mode=='whitelist')
            p=(d/'source.log').read_text();q=(d/'sink.log').read_text()
            assert 'Ignoring getheaders' in p
            def load_log(key,log=q):
                return [(i,l) for i,l in enumerate(log.splitlines(),1) if key in l]
            ibd,=load_log('Received msg InIBD')
            opened=load_log('SyncProtocol.connected')
            closed=load_log('SyncProtocol.disconnected')
            before=datetime.datetime.fromisoformat(ready['time']).timestamp()
            assert (seconds(ibd[1])<before and session(ibd[1])==session(opened[0][1]))
            out={'source':src,'sink':dst,'mode':mode,'n_sessions':len(opened),'completed':end['success'],'bans':0,'height':end['qtip'][0],'record':d.name,
                'elapsed_seconds':round(end['elapsed'],3),'ready':ready['time'],'finished':end['time'],'ibd_line':ibd[0]}
            if not end['success']:
                assert end['elapsed']>=plan['timeout']
                yield out
                continue
            assert end['ptip']==end['qtip']==[2048,hashes[-1]] and not end['pibd'] and not end['qibd']
            assert end['qp']==[{'outbound':True,'sync':True}] and end['pp']==[{'outbound':False,'sync':True}]
            verified=state['verified']
            assert verified['pairs']==2048 and all(x['block_hash']==hashes[-1] and int(x['block_number'],16)==2048 for x in verified['idx'])
            raw=json.loads((d/'digests.json').read_text())
            assert len(set(raw))==len(raw)==2048 and all(re.fullmatch('[0-9a-f]{64}',h) for h in raw)
            for log,prefix in [(p,'respond_block'),(q,'BlockProcess received block')]:
                pairs=sorted((int(i),h) for i,h in re.findall(prefix+r' (\d+) Byte32\((0x\w+)\)',log))
                assert pairs==list(enumerate(hashes[1:],1))
                assert f'Indexer append 2048, Byte32({hashes[-1]})' in log
            first=load_log('Received msg SendHeaders')[0]
            assert session(first[1])==session(opened[-1][1]) and seconds(first[1])>before
            assert len(opened)==(1 if mode=='whitelist' else 2)
            if mode=='ordinary':
                assert opened[0][0]<ibd[0]<closed[0][0]<opened[1][0]<first[0]
                assert seconds(opened[1][1])>before and session(ibd[1])!=session(first[1])
                out.update(redial_s=round(seconds(opened[1][1])-seconds(ibd[1]),3),redial_line=opened[1][0])
            else:
                assert session(ibd[1])==session(first[1]) and not [c for c in closed if c[0]<first[0]]
            assert re.findall(r'headers len=(\d+)',p)[:2]==['2000','48']
            out.update(first_header_after_ibd=round(seconds(first[1])-seconds(ibd[1]),3),
                first_header_after_ready=round(seconds(first[1])-before,3),first_header_line=first[0],verified_pairs=2048)
            yield out
if __name__=='__main__':
    modes=sys.argv[1:] or ['ordinary','whitelist']
    assert set(modes)<={'ordinary','whitelist'}
    complete = True
    for row in cases(modes):
        print(json.dumps(row))
        complete = complete and row['completed']
    if not complete:
        sys.exit('At least one case did not catch up within the observation window.')
