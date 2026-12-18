from common import *
import collections,concurrent.futures
p=q=None
def checked(peers,x):
    assert len(peers)<=1 and all(y['node_id']==x.id for y in peers)
    return bool(peers) and {'0x64','0x65'}<={a['id'] for a in peers[0]['protocols'] if a['version']=='3'}
def as_pair():
    ps=p.rpc("get_peers");qs=q.rpc("get_peers")
    return checked(ps,q) and checked(qs,p) and qs[0]['is_outbound'] and not ps[0]['is_outbound']
def indexers():
    return all(n.rpc('get_indexer_tip')['block_hash']==p.tip()[1] for n in [p,q])
def count(n):
    return collections.Counter(re.findall(r'(?i)received msg (\w+) from SessionId',n.log.read_text()))
def decode_raw(args):
    i,h=args
    x=p.rpc('get_block_by_number',hex(i),'0x0')
    y=q.rpc('get_block_by_number',hex(i),'0x0')
    assert x and x==y and x.startswith('0x'),i
    assert q.rpc('get_block_hash',hex(i))==h
    data=bytes.fromhex(x[2:])
    return {'height':i,'hash':h,'length':len(data),'sha':hashlib.sha256(data).hexdigest()}
try:
    p=setup(origin,start_port);p.start()
    issued_cells(p)
    assert p.boot_state["ibd"]
    hashes=build(p,2044,2007)
    assert len(hashes)==2045 and not p.rpc('sync_state')['ibd']
    # Proposals and a non-cellbase transaction included before the cold node starts.
    h=p.send(tx(2))
    hashes+=p.mine(4)
    assert p.status(h)=='committed'
    assert p.tip()==[2048,hashes[-1]] and not p.rpc('get_peers')
    (run/'source.json').write_text(json.dumps(hashes))
    q=setup(other,start_port+10,p if mode=='whitelist' else None)
    q.start()
    state=q.boot_state
    emit('cold_start',source=origin,receiver=other,mode=mode,state=state,anchor=p.tip())
    if mode=='ordinary':
        assert not q.rpc('get_peers')
        q.rpc('add_node',p.id,'/ip4/127.0.0.1/tcp/'+str(p.port+1))
    wait('join',as_pair,20)
    start=time.monotonic()
    with (run/'states.jsonl').open('w') as writer:
        while True:
            sync=q.rpc('sync_state')
            assert as_pair()
            print(json.dumps(dict(elapsed=time.monotonic()-start,sync=sync)),file=writer)
            if sync['tip_hash']==hashes[-1] and not sync['ibd']:break
            if time.monotonic()-start>75:raise RuntimeError(('stalled',sync))
            time.sleep(.045)
    assert q.status(h)=='committed' and q.tip()==p.tip()
    emit('caught_up',tip=q.tip(),state=sync,source_messages=count(p),received=count(q))
    wait('index',indexers,18)
    # Only A (or the control source) sends the new transaction, and then generates all blocks.
    t=p.send(tx(1))
    wait('tx in both',lambda:t in q.pool() and t in p.pool())
    assert q.status(t)=='pending'
    for _ in range(4):
        bh=p.mine()[0]
        q.gate(bh)
        hashes.append(bh)
    assert all(n.status(t)=='committed' for n in (p,q))
    wait('index',indexers,18)
    assert as_pair()
    emit('following',tip=q.tip(),tx=t,historical=h,index=q.rpc('get_indexer_tip'),messages=count(q))
    sent=dict((int(i),h) for i,h in re.findall(r'respond_block (\d+) Byte32\((0x\w+)\)',p.log.read_text()))
    received=dict((int(i),h) for i,h in re.findall(r'BlockProcess received block (\d+) Byte32\((0x\w+)\)',q.log.read_text()))
    expected=dict(enumerate(hashes[1:2049],1))
    emit('logs',sent=len(sent),received=len(received),matching=sent==received==expected)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        proof=list(pool.map(decode_raw,enumerate(hashes[1:],1)))
    (run/'blocks.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in proof))
    assert as_pair() and not any(n.rpc('get_banned_addresses') for n in [p,q])
    emit('verified',raw_equal=len(proof),ibd_start=state['ibd'],tip=q.tip(),log_matches=sent==received==expected,no_bans=True)
finally:
    if q:q.stop()
    if p:p.stop()
