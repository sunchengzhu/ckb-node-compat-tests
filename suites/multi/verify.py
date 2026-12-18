"""Recheck session topology, dual contribution, single-source catch-up, shutdown and chain consistency using the recorded artifacts."""
from pathlib import Path
import gzip,re,hashlib,json,sys,tomllib
if not __debug__:
    raise SystemExit('Run with Python assertions enabled')
root=Path(__file__).resolve().parent
assert root.name=='multi'
def rows(f):return [json.loads(l) for l in f.read_text().splitlines()]
def sha(f):
    with f.open('rb') as s:return hashlib.file_digest(s,'sha256').hexdigest()
def matched_logs(case):
    def read(f):
        if f.exists():return f.read_bytes()
        with gzip.open(str(f)+'.gz','rb') as fi:return fi.read()
    return {k:read(case/(k+'.log')) for k in 'ABD'}
def idsessions(data):
    sid=re.findall(rb'SessionOpen\(SessionId\((\d+)\), /ip4/127.0.0.1/tcp/\d+/p2p/([a-zA-Z0-9]+)\)',data)
    assert data.count(b'SessionOpen(SessionId(')==len(sid)
    return [(x.decode(),y.decode()) for x,y in sid]
def portions(data,source):
    label=rb'respond_block' if source else rb'BlockProcess received block'
    return {(int(n),h) for n,h in re.findall(label+rb' (\d+) Byte32\((0x[0-9a-f]{64})\)',data)}
def byte_check(path,cols,end,oracle):
    with path.open() as f:
        assert len(next(f).split())==cols+1
        count=0
        for i,line in enumerate(f):
            h,*vs=line.split()
            assert int(h)==i and len(vs)==cols and len(set(vs))==1 and len(vs[0])==64
            if i in oracle:assert vs[0]==oracle[i]
            count+=1
        assert count==end+1
def verify(case):
    events=rows(case/'log.jsonl')
    e={x['step']:x for x in events}
    first=events[0];target=first['target']
    starts=[x for x in events if x['step']=='start']
    ends=[x for x in events if x['step'] in ('crash','stop')]
    ok='pass' in e
    timed='error' in e and 'TimeoutError: returnee resync' in e['error']['trace']
    observed='no_convergence' in e
    assert 'cleanup_error' not in e and (ok or observed or timed)
    if observed:assert e['no_convergence']['elapsed']>0
    extra=[x['block'] for x in events if x['step']=='new_block']
    count=len(extra)
    assert {(x['node'],x['pid']) for x in starts}=={(x['node'],x['pid']) for x in ends}
    assert all(x['code']==(0 if x['step']=='stop' else -9) for x in ends)
    crash='crash' in e;fork=first['step']=='fork_case';split='split' in e and not fork
    assert len(starts)==len(ends)==3+int(crash)
    assert len({x['genesis'] for x in starts})==1
    ids={x['node']:x['id'] for x in starts}
    assert len(set(ids.values()))==3 and all(ids[x['node']]==x['id'] for x in starts)
    names={v:k for k,v in ids.items()}
    drop=first.get('cut')
    stay={'A':'B','B':'A'}.get(drop)
    logs=matched_logs(case)
    ses={k:[(sid,names[ident]) for sid,ident in idsessions(data)] for k,data in logs.items()}
    assert all({v for sid,v in ses[k]}=={'D'} and len(ses[k])==1+int(crash and drop==k) for k in 'AB'),ses
    assert set(v for sid,v in ses['D'][:2])==set('AB') and [v for sid,v in ses['D'][2:]]==([drop] if crash else []),ses
    assert not any(b'panicked at' in data for data in logs.values())
    alert=[]
    for k,data in logs.items():
        for err in re.findall(rb' ERROR [^\n]+',data):
            alert.append(err.decode(errors='replace')[:260])
    for k in 'ABD':
        c=tomllib.loads((case/k/'ckb.toml').read_text())
        n=c['network']
        assert not n.get('whitelist_only') and not n.get('whitelist_peers') and not n['dns_seeds'] and not n['bootnodes']
        assert n['listen_addresses'][0].startswith('/ip4/127.0.0.1/') and not n['upnp'] and 'Discovery' not in n['support_protocols']
    for event in events:
        for k,node in event.get('snapshot',{}).items():
            assert node['bans']==[]
            for p in node['peers']:assert p['node_id'] in ids.values()
    def synced(step,ns):
        snap=e[step]['snapshot']
        assert set(snap)==set(ns)
        tip=snap['D']['tip']
        for k,x in snap.items():
            assert x['tip']==tip and int(x['index']['block_number'],16)==tip[0] and x['index']['block_hash']==tip[1]
            assert not x['sync']['ibd'] and x['sync']['tip_hash']==tip[1] and not x['bans']
            assert {names[p['node_id']] for p in x['peers']}==(set(ns)-{'D'} if k=='D' else {'D'})
        return tip
    if ok:end=synced('pass','ABD' if crash or fork else stay+'D')
    else:
        assert split
        if timed:
            last=e['pilot_timeout']['snapshot']
            latest={k:last[k]['tip'] for k in 'ABD'}
            assert all(not last[k]['bans'] for k in 'ABD')
        else:
            last=e['no_convergence']['snapshot']
            latest={k:last[k]['tip'] for k in 'ABD'}
            # A timeout may involve the indexer even if block tips match.
        end=latest['D']
    result=dict(case=case.name,status='pass' if ok else 'timeout_90' if timed else 'observation_timeout',receiver=first['receiver'],A=first['A'],B=first['B'],end=end[0])
    detail=dict(**result,sessions=ses,tip=end,extra_errors=alert,processes=len(starts))
    if fork or split:
        f=e['split']
        assert len(f['short'])==2 and len(f['strong'])==4 and f['strong'][0]!=f['short'][0]
        assert f['snapshot']['B']['tip']==[target+4,f['strong'][-1]]
        assert f['snapshot']['A']['tip']==[target+2,f['short'][-1]]
        if ok:
            assert synced('rejoined','ABD')==[target+4+count,(f['strong']+extra)[-1]]
            assert end[0]==target+7+count
        else:
            detail['observed_tips']=latest
    if fork:
        assert e['split']['snapshot']['D']['tip']==[target+2,e['split']['short'][-1]]
        assert len(e['pass']['identical'])==8 and len(e['rejoined']['identical'])==5
        assert [x['miner'] for x in events if x['step']=='follow']==list('ABD')
        assert e['D_switched']['snapshot']['D']['tip']==[target+4,e['split']['strong'][-1]]
        result.update(mode='fork',D_s=e['D_switched']['seconds'],A_s=e['A_switched']['seconds'])
    else:
        pre=e['pre_cut'];iso=e['isolated'];pr=pre['point']
        b=pre['snapshot']['D']
        assert b['sync']['ibd'] and pr['ibd'] and pr['h']>0 and pr['u']<target and min(pr['counts'])>=128
        assert set(names[x['node_id']] for x in b['peers'])==set('AB')
        flight=next(int(x['sync_state']['inflight_count'],16) for x in b['peers'] if names[x['node_id']]==drop)
        assert not crash or flight>=1
        assert iso['snapshot']['D']['sync']['ibd'] and iso['snapshot']['D']['peers'][0]['node_id']==ids[stay]
        before={k:logs[k][:pre['offsets'][k]] for k in 'ABD'}
        blocks={k:portions(v,k!='D') for k,v in before.items()}
        exact={k:(blocks[k]-blocks[other]) & blocks['D'] for k,other in [('A','B'),('B','A')]}
        assert [len(exact[k]) for k in 'AB']==pr['counts']
        msgs={k:before['D'].count(f'Received msg SendBlock from SessionId({sid})'.encode()) for sid,k in ses['D'][:2]}
        assert min(msgs.values())>=128
        at={k:set(portions(logs[k][iso['offsets'][k]:],k!='D')) for k in [stay,'D']}
        new={(h,v) for h,v in at['D']&at[stay] if h<=target and (h,v) not in blocks['D']}
        assert len(new)>500 and max(h for h,v in new)==target
        snaps=[x for x in rows(case/'states.jsonl') if 'peer' in x]
        assert snaps and all(x['peer']==ids[stay] for x in snaps)
        caught=synced('caught_up',stay+'D')
        assert not snaps[-1]['ibd'] and snaps[-1]['h']==caught[0]
        if split:
            branch=e['split']['short' if stay=='A' else 'strong']
            assert caught==[target+len(branch),branch[-1]]
        else:
            assert caught==starts[0]['tip'] and [x['from_node'] for x in events if x['step']=='follow']==[stay,'D']
            assert all(len(x['hashes'])==4 for x in events if x['step']=='follow')
        reference=(case/'reference.jsonl').read_bytes()
        detail['oracle_sha256']=hashlib.sha256(reference).hexdigest()
        oracle={i:h for i,unused,h in map(json.loads,reference.splitlines())}
        assert len(oracle)==target
        pairend=caught[0] if split else target+8
        byte_check(case/'block-sha256.tsv',2,pairend,oracle)
        assert e['blocks_equal']['through']==pairend
        if crash:
            assert e['crash']['node']==drop and starts[-1]['node']==drop and starts[-1]['tip']==pre['snapshot'][drop]['tip']
            assert not e['stale_return']['snapshot'][drop]['peers']
            assert synced('pair_pass',stay+'D')[0]==pairend
            if ok:
                assert synced('rejoined','ABD')[0]==(target+4+count if split else pairend)
                assert [x['miner'] for x in events if x['step']=='follow_all']==[drop,stay,'D']
                assert end[0]==target+(7 if split else 11)+count
                byte_check(case/'rejoined-sha256.tsv',3,end[0],oracle)
        else:assert end[0]==pairend
        result.update(mode='split-crash' if split else 'crash' if crash else 'clean',cut=drop,at_height=pr['h'],received=pr['counts'],single=len(new),caught=caught[0])
        detail.update(point=pr,confirmed_from_each=pr['counts'],messages_by_session=msgs,cut_peer_inflight=flight,
                      best_header=int(b['sync']['best_known_block_number'],16),single_peer_samples=len(snaps),single_after_cut=len(new),
                      seconds_to_tip=e['caught_up']['seconds'],range_checked=[0,pairend],rejoined_checked=[0,end[0]] if crash and ok else None)
        if split and drop=='B':
            # Record the actual header observed at cutoff, regardless of dial order.
            best=detail['best_header']
            result['known_header']=best
            result['known_branch']={target+2:'short',target+4:'long'}.get(best,'other')
            periods=[x for x in events if x['step'] in ('idle','activity')]
            if periods:
                result['mode']='live' if extra else 'idle'
                result['elapsed']=e['converged' if ok else 'no_convergence']['elapsed']
                aligned=next((x for x in periods if len({n['tip'][1] for n in x['snapshot'].values()})==1),None)
                if aligned:
                    detail['first_sample_equal_s']=aligned['elapsed']
                    result['blocks_at_first_aligned_sample']=len(aligned['extra'])
                if not ok:
                    detail['tips_at_timeout']=latest
            elif timed: result['mode']='pilot'
    detail['summary']=result
    artifacts=[f for f in case.rglob('*') if f.is_file() and 'data' not in f.relative_to(case).parts and f.name!='verified.json']
    detail['artifacts']={str(p.relative_to(case)):sha(p) for p in sorted(artifacts)}
    (case/'verified.json').write_text(json.dumps(detail,indent=2)+'\n')
    print(case.name,result['status'],result.get('known_branch'),result.get('received'),result.get('single'),result.get('end'),alert[:2],flush=True)
    return result
if __name__=='__main__':
    cases=sorted(p.parent for p in root.glob('*/log.jsonl'))
    if not cases: raise SystemExit('No local runs found. Run one of the cases in README.md first.')
    for case in cases:
        events=rows(case/'log.jsonl')
        if '--finished' in sys.argv and events[-1]['step']!='stop':continue
        if '--pending' in sys.argv and ((case/'verified.json').exists() or events[-1]['step']!='stop'):continue
        print('checking',case.name,flush=True)
        verify(case)
