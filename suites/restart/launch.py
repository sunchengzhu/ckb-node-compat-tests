"""Only controls our own Popen children under a fresh local ckb_dev with whitelist isolation."""
from common import *
shutil.copy2(__file__,run/'launch.py')
p=q=None

liveblocks=32
def connected():
    ps=p.rpc('get_peers');qs=q.rpc('get_peers')
    for links,peer in [(ps,q),(qs,p)]:
        assert len(links)<=1 and all(x['node_id']==peer.id for x in links)
        if not links or not {'0x64','0x65'}<={x['id'] for x in links[0]['protocols'] if x['version']=='3'}:return False
    return qs[0]['is_outbound'] and not ps[0]['is_outbound']
def sync(to_crash):
    began=time.monotonic()
    with (run/'states.jsonl').open('a') as f:
        while True:
            s=q.rpc('sync_state')
            now=time.monotonic()
            v=int(s['tip_number'],16);u=int(s['unverified_tip_number'],16)
            if to_crash and s['ibd'] and v>=5000 and u-v>=128 and u<target:
                assert q.path==run/'receiver' and q.proc.poll() is None and q.proc.args[0]==str(base/('ckb'+other))
                if action=='kill':
                    q.proc.kill()
                else:
                    q.proc.send_signal(signal.SIGINT)
                mark=time.monotonic()
                code=q.proc.wait(timeout=60)
                assert code==(-signal.SIGKILL if action=='kill' else 0)
                assert hashes[v]==s['tip_hash'] and hashes[u]==s['unverified_tip_hash']
                emit('interrupted',pid=q.proc.pid,verified=v,downloaded=u,gap=u-v,current=s,exit=code,
                     signal_delay_ms=round((mark-now)*1e3,3),elapsed=round(mark-began,3),cut=q.log.stat().st_size)
                return s
            if to_crash and v>=11000:raise RuntimeError(('missed window',s))
            print(json.dumps(dict(t=now-began,state=s,before_stop=to_crash)),file=f)
            assert s['tip_hash']==hashes[v]
            if not to_crash and v==target and not s['ibd']:return s
            if now-began>300:raise TimeoutError(s)
            time.sleep(.002 if to_crash and v>4800 else .06)
def compare(i):
    x,y=(node.rpc('get_block_by_number',hex(i),'0x0') for node in (p,q))
    assert x==y and x.startswith('0x') and q.rpc('get_block_hash',hex(i))==hashes[i],i
    return [i,hashes[i],hashlib.sha256(bytes.fromhex(x[2:])).hexdigest()]
def indexed():
    return all((n.rpc('get_indexer_tip') or {}).get('block_hash')==hashes[-1] for n in (p,q))
try:
    emit('params',source=origin,receiver=other,mode=mode,action=action,target=target,live=liveblocks,port=start_port)
    p=setup(origin,start_port)
    p.start()
    issued_cells(p)
    hashes=build(p,target-4,target-41)
    t=p.send(tx(3))
    hashes+=p.mine(4)
    assert p.status(t)=='committed' and p.tip()==[target,hashes[-1]] and not p.rpc('sync_state')['ibd']
    assert not p.rpc('get_peers')
    (run/'source.json').write_text(json.dumps(hashes))
    q=setup(other,start_port+10,p)
    q.start()
    assert q.boot_state['ibd'] and q.boot_state['tip_number']=='0x0'
    wait('join',connected,40)
    emit('joined',source=p.tip(),state=q.rpc('sync_state'))
    if action!='normal':
        saved=sync(True)
        assert (q.path/'data/db/CURRENT').exists()
        wait('disconnect',lambda:not p.rpc('get_peers'),30)
        tb=time.monotonic()
        q.start()
        resumed=int(q.boot_state['tip_number'],16)
        emit('resumed',verified=resumed,downloaded=int(q.boot_state['unverified_tip_number'],16),state=q.boot_state,seconds=round(time.monotonic()-tb,3))
        assert q.boot_state['tip_hash']==hashes[resumed]
        wait('join after restart',connected,60)
    s=sync(False)
    assert q.tip()==p.tip()==[target,hashes[-1]] and q.status(t)=='committed'
    wait('indexers',indexed,60)
    emit('caught_up',state=s,source=p.tip(),destination=q.tip(),index=q.rpc('get_indexer_tip'),historic_tx=t)
    live=[]
    for i in range(liveblocks//4):
        x,y=(p,q) if i%2==0 else (q,p)
        h=x.send(tx(5+i))
        wait('relay',lambda: y.status(h)=='pending' and h in y.pool(),30)
        for j in range(4):
            bh=x.mine()[0]
            y.gate(bh);hashes.append(bh)
        assert x.status(h)==y.status(h)=='committed'
        live.append([x.role,h,x.tip()[0]])
    wait('live indexers',indexed,60)
    assert connected()
    emit('followed',txs=live,tip=p.tip())
    with (run/'blocks.jsonl').open('w') as f,concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        for v in pool.map(compare,range(1,len(hashes))):print(json.dumps(v),file=f)
    bans=[n.rpc('get_banned_addresses') for n in (p,q)]
    assert not any(bans) and connected() and indexed()
    emit('passed',same_blocks=len(hashes)-1,tip=q.tip(),source_tip=p.tip(),indexes=[n.rpc('get_indexer_tip') for n in (p,q)],bans=bans)
finally:
    try:
        if q:q.stop()
    finally:
        if p:p.stop()
