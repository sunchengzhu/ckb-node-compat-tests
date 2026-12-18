"""Offline consistency checks. No network or process operations."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import datetime, hashlib, json, re, sys, tomllib, collections
base=Path(__file__).resolve().parent
def records(path):
    for line in path.open():
        yield json.loads(line)
def check(path):
    steps=list(records(path/'results.jsonl')); events={e['step']:e for e in steps}
    params=events["params"]; cold=params['target'];end=cold+32
    src,dst,act=params['source'],params['receiver'],params['action']
    r=dict(name=path.name,source=src,receiver=dst,action=act)
    def elapsed(a,b):
        stamp=lambda e:datetime.datetime.fromisoformat(events[e]['time'])
        return round((stamp(b)-stamp(a)).total_seconds(),3)
    starts=[x for x in steps if x['step']=='start']
    assert all(e['chain']=='ckb_dev' and e['version'] for e in starts)
    assert starts[0]['role']=='source' and starts[0]['label']==src
    assert all(e['label']==dst and e['role']=='receiver' for e in starts[1:])
    assert len({e['id'] for e in starts[1:]})==1 and starts[0]['id']!=starts[1]['id']
    assert len(starts)==(2 if act=='normal' else 3)
    assert [x['returncode'] for x in steps if x['step']=='stop']==[0,0]
    assert steps[-1]['role']=='source' and steps[-2]['role']=='receiver'
    for role in ('source','receiver'):
        cfg=tomllib.loads((path/role/'ckb.toml').read_text())
        net=cfg['network']; rpc=cfg['rpc']['listen_address']
        assert net['bootnodes']==net['dns_seeds']==[] and net['max_outbound_peers']==0
        assert rpc.startswith('127.0.0.1:') and 33000<=int(rpc.split(':')[-1])<=35998
        assert net['listen_addresses']==['/ip4/127.0.0.1/tcp/'+str(int(rpc.split(':')[-1])+1)]
        if role=='receiver':
            assert net['whitelist_only'] and net['whitelist_peers']==[source_addr+'/p2p/'+starts[0]['id']]
        else:source_addr=net['listen_addresses'][0]
    hashes=json.loads((path/'source.json').read_text())
    assert len(hashes)==cold+1 and starts[0]['tip']==starts[1]['tip']==[0,hashes[0]]
    assert events['joined']['state']['ibd']
    for n,(i,h,digest) in enumerate(records(path/'blocks.jsonl'),1):
        assert i==n and re.fullmatch('[0-9a-f]{64}',digest) and re.fullmatch('0x[0-9a-f]{64}',h)
        if n<=cold: assert h==hashes[i]
        else:hashes.append(h)
    assert n==end and len(set(hashes))==end+1
    reverse={h:i for i,h in enumerate(hashes)}
    done=events['passed']
    assert done['same_blocks']==end and done['tip']==done['source_tip']==[end,hashes[end]]
    assert done['bans']==[[],[]]
    assert all(int(t['block_number'],16)==end and t['block_hash']==hashes[end] for t in done['indexes'])
    txs=events['followed']['txs']
    assert events['followed']['tip']==done['tip'] and [t[0] for t in txs]==['source','receiver']*4
    assert [t[2] for t in txs]==list(range(cold+4,end+1,4))
    assert len({t[1] for t in txs}|{events['caught_up']['historic_tx']})==9
    hit=events['caught_up']
    assert not hit['state']['ibd'] and hit['source']==hit['destination']==[cold,hashes[cold]]
    assert hit['index']['block_hash']==hashes[cold]
    for row in records(path/'states.jsonl'):
        s=row['state'];assert hashes[int(s['tip_number'],16)]==s['tip_hash']
    cut=0
    if act!='normal':
        crash=events['interrupted'];rest=events['resumed'];cut=crash['cut']
        assert crash['pid']==starts[1]['pid'] and crash['exit']==(-9 if act=='kill' else 0)
        assert crash['gap']==crash['downloaded']-crash['verified']>=128
        assert crash['verified']>=5000 and crash['downloaded']<cold
        for e,s in ((crash,crash['current']),(rest,rest['state'])):
            assert s['ibd'] and s['tip_hash']==hashes[e['verified']] and s['unverified_tip_hash']==hashes[e['downloaded']]
            assert int(s['tip_number'],16)==e['verified'] and int(s['unverified_tip_number'],16)==e['downloaded']
        assert rest['verified']>=crash['verified'] and rest['verified']<cold
        r.update(before=[crash['verified'],crash['downloaded']],after=[rest['verified'],rest['downloaded']],exit=crash['exit'],restart_to_tip_s=elapsed('resumed','caught_up'))
    r.update(connected_at=events['joined']['time'],caught_at=hit['time'],seconds=elapsed('joined','caught_up'),cold=cold,final=end,final_hash=hashes[end],live_tx=len(txs))
    headers=[]; idx=[set(),set()]; sender=set(); got=[set(),set()]; reboot=[]; compact=[0,0]
    for k,name in enumerate(('source','receiver')):
        pattern=re.compile(rb'(?:respond_block|BlockProcess received block) (\d+) Byte32\((0x[0-9a-f]{64})\)')
        index=re.compile(rb'Indexer append (\d+), Byte32\((0x[0-9a-f]{64})\)')
        current_tip=re.compile(rb'current tip: (\d+)-Byte32\((0x[0-9a-f]{64})\)')
        pos=0
        with (path/(name+'.log')).open('rb') as f:
            for no,line in enumerate(f,1):
                phase=int(cut>0 and pos>=cut);pos+=len(line)
                if b'headers len=' in line and not k: headers.append(int(re.search(rb'headers len=(\d+)',line)[1]))
                if b'Indexer append ' in line:
                    pair=index.search(line)
                    if pair:
                        i=int(pair[1]);assert hashes[i]==pair[2].decode();idx[k].add(i)
                if (b'respond_block ' in line and not k) or (b'BlockProcess received block ' in line and k):
                    pair=pattern.search(line)
                    if pair:
                        i=int(pair[1]);assert hashes[i]==pair[2].decode();(got[phase] if k else sender).add(i)
                if b'received msg CompactBlock' in line:compact[k]+=1
                if k and phase and b'current tip: ' in line:
                    pair=current_tip.search(line)
                    if pair:reboot.append([no,int(pair[1]),reverse[pair[2].decode()]])
    desired=set(range(1,cold+1))
    assert desired<=sender, (r['name'],'sender',len(desired-sender))
    assert desired<=(got[0]|got[1]),(r['name'],'receiver',sorted(desired-got[0]-got[1])[:10])
    assert set(range(1,end+1))<=idx[0] and end in idx[1]
    assert all(x>=16 for x in compact)
    expect=[2000]*(cold//2000)+[cold%2000]
    assert headers[:len(expect)]==expect,headers
    r.update(headers=headers,downloads=len(sender),received=len(got[0]|got[1]),indexes_logged=list(map(len,idx)),compact=compact)
    if act!='normal':
        assert reboot and got[0] and got[1]
        r.update(first_receive_after=min(got[1]),last_receive_before=max(got[0]),startup_log_line_height_and_hash_height=reboot,redo_heights=len(got[1]&got[0]))
    return r
if __name__=='__main__':
    targets=list(map(Path,sys.argv[1:])) if len(sys.argv)>1 else sorted(f.parent for f in base.glob('[AB]-[AB]-*/results.jsonl'))
    out=[]
    for t in targets:
        r=check(t);out.append(r);print(json.dumps(r),flush=True)
    if len(sys.argv)==1:
        cross=[('A','B'),('B','A')]
        assert len(out)==8 and {(v['source'],v['receiver'],v['action']) for v in out}=={(p,q,a) for p,q in cross for a in ['kill','clean','normal']}|{('A','A','kill'),('B','B','kill')}
