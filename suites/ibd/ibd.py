"""Isolated single-source IBD. After the initial connection no add/remove/restart is permitted."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import os,sys,tomllib,hashlib,concurrent.futures,contextlib
os.umask(0o077)
os.environ.update(RAYON_NUM_THREADS='2',TOKIO_WORKER_THREADS='2')
root=Path(__file__).resolve().parent
base=root.parents[1]/'devnet'
origin,other,mode,port0,timeout=sys.argv[1:]
port0=int(port0); timeout=float(timeout)
assert origin in ('A','B') and other in ('A','B') and mode in ('ordinary','whitelist')
assert 30000<=port0<=32985 and 360<=timeout<=1800
for line in (base/'SHA256SUMS').read_text().splitlines()[:5]:
    sha,name=line.split()
    if name in ['ckbA','ckbB','always_success','compat.py']:
        assert hashlib.sha256((base/name).read_bytes()).hexdigest()==sha
s=(base/'compat.py').read_text().split('def join():')[0]
s=s.replace('base=Path(__file__).resolve().parent','').replace('run=base / datetime.datetime.now().strftime("run-%Y%m%d-%H%M%S")',"run=root/(origin+'-'+other+'-'+mode+'-'+str(port0))")
s=s.replace('time.time()-300','time.time()-52*3600')
s=s.replace('assert self.port in (28614,28624)','assert self.port in (port0,port0+10)')
s=s.replace("assert not self.rpc('sync_state')['ibd']","assert self.rpc('sync_state')['ibd']")
s=s.replace("self.path=run/label;self.log=run/(label+'.log')","self.role='source' if port==port0 else 'sink';self.path=run/self.role;self.log=run/(self.role+'.log')")
s=s.replace("config=config.replace('connect_outbound_interval_secs = 15','connect_outbound_interval_secs = 3')","""config=re.sub(r'286[12]4',str(port),config)
        config=re.sub(r'286[12]5',str(port+1),config)
        outbound=1 if mode=='ordinary' and self.role=='sink' else 0
        config=config.replace('max_outbound_peers = 8',f'max_outbound_peers = {outbound}')
        config=config.replace('[rpc]','[rpc]\\nthreads = 2',1).replace('[tx_pool]','[tx_pool]\\nmax_tx_verify_workers = 2',1)""")
s=s.replace("emit('start',label=self.label","emit('start',role=self.role,label=self.label")
s=s.replace('emit("stop",label=self.label','emit("stop",role=self.role,label=self.label')
exec(compile(s,str(base/'compat.py'),'exec'))
(run/'helper.txt').write_text(s)
def setup(ver,port,peer=None):
    n=Node(ver,port,peer)
    cfg=tomllib.loads((n.path/'ckb.toml').read_text())
    c=cfg['network']
    assert not c['bootnodes'] and not c['dns_seeds'] and c['connect_outbound_interval_secs']==15
    assert c['listen_addresses']==[f'/ip4/127.0.0.1/tcp/{port+1}'] and cfg['rpc']['listen_address']==f'127.0.0.1:{port}'
    assert c['max_outbound_peers']==int(mode=='ordinary' and n.role=='sink')
    if peer:assert c['whitelist_only'] and len(c['whitelist_peers'])==1 and c['whitelist_peers'][0].endswith(peer.id)
    else:assert not c.get('whitelist_only')
    return n
def peer(n,m):
    peers=n.rpc('get_peers')
    assert len(peers)<=1 and all(y['node_id']==m.id for y in peers)
    return [{'outbound':y['is_outbound'],'sync':any(int(g['id'],16)==100 and g['version']=='3' for g in y['protocols'])} for y in peers]
def snap(step,**kwargs):
    a,b=p.rpc('sync_state'),q.rpc('sync_state')
    bans=[len(x.rpc('get_banned_addresses')) for x in (p,q)]
    emit(step,ptip=p.tip(),qtip=q.tip(),pibd=a['ibd'],qibd=b['ibd'],pp=peer(p,q),qp=peer(q,p),idx=[x.rpc('get_indexer_tip') for x in (p,q)],bans=bans,**kwargs)
def raw(i):
    x,y=[n.rpc('get_block_by_number',hex(i),'0x0') for n in (p,q)]
    assert x==y and x and x.startswith('0x')
    return hashlib.sha256(bytes.fromhex(x[2:])).hexdigest()
def mine(begin,end):
    for i in range(begin,end+1):
        block=wait('template',lambda:(t if (t:=p.rpc('get_block_template'))['parent_hash']==hashes[-1] else None))
        if i<2048:block['current_time']=hex(gstamp+i*16000)
        hashes.append(p.rpc('generate_block_with_template',block))
    assert p.tip()==[end,hashes[-1]]
p=q=None
try:
    emit('plan',source=origin,receiver=other,mode=mode,port=port0,timeout=timeout)
    p=setup(origin,port0)
    p.start()
    hashes=[p.tip()[1]];gstamp=int(p.rpc('get_tip_header')['timestamp'],16)
    mine(1,1024)
    assert p.rpc('sync_state')['ibd']
    q=setup(other,port0+10,p if mode=='whitelist' else None)
    q.start()
    assert q.tip()==[0,hashes[0]]
    if mode=='ordinary':
        q.rpc('add_node',p.id,f'/ip4/127.0.0.1/tcp/{port0+1}')
        emit('initial_add')
    wait('InIBD at receiver',lambda:'Received msg InIBD' in q.log.read_text(),35)
    refused=time.monotonic()
    time.sleep(.45)
    assert 'Ignoring getheaders' in p.log.read_text() and q.tip()[0]==0
    snap('both_ibd')
    mine(1025,2048)
    wait('source exit IBD',lambda:not p.rpc('sync_state')['ibd'],5)
    start=time.monotonic()
    snap('ready',delay=start-refused)
    (run/'source.json').write_text(json.dumps(hashes))
    ready=False;high=0;last=-30;first=False
    while True:
        elapsed=time.monotonic()-start
        v=q.tip()
        if elapsed-last>=15 or (not first and v[0]>0):
            snap('tick',elapsed=elapsed)
            first=first or v[0]>0
            last=elapsed
        if v==[2048,hashes[-1]] and not q.rpc('sync_state')['ibd']:
            ready=True
            break
        if elapsed>=timeout:break
        time.sleep(.18 if elapsed<32 or 290<=elapsed<=320 else .5)
    snap('conclusion',success=ready,elapsed=time.monotonic()-start)
    if ready:
        wait('index agreement',lambda:all(n.rpc('get_indexer_tip')['block_hash']==hashes[-1] for n in (p,q)),15)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex: digests=list(ex.map(raw,range(1,2049)))
        (run/'digests.json').write_text(json.dumps(digests))
        snap('verified',pairs=len(digests))
finally:
    try:
        if q:q.stop()
    finally:
        if p:p.stop()
if not ready: raise TimeoutError('receiver did not catch up')
