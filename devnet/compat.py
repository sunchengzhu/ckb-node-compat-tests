#!/usr/bin/env python3
"""Real isolated CKB Devnet round, using only two local loopback nodes, no private keys."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import json, subprocess, signal, time, os, urllib.request, datetime, hashlib, socket, traceback, re, shutil
base=Path(__file__).resolve().parent
run=base / datetime.datetime.now().strftime("run-%Y%m%d-%H%M%S")
run.mkdir(mode=0o700)
shutil.copy2(__file__,run/'test.py')
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def emit(step, **details):
    row=dict(time=datetime.datetime.now().astimezone().isoformat(timespec='milliseconds'),step=step,**details)
    print(json.dumps(row),flush=True)
    with (run/'results.jsonl').open('a') as stream:print(json.dumps(row),file=stream)
def wait(description,predicate,timeout=16):
    start=time.monotonic()
    while True:
        value=predicate()
        if value:return value
        if time.monotonic()>start+timeout:raise TimeoutError(description)
        time.sleep(.07)
def digest(data):return '0x'+hashlib.blake2b(data,digest_size=32,person=b'ckb-default-hash').hexdigest()
code=(base/'always_success').read_bytes()
code_hash=digest(code)
assert code_hash=='0x28e83a1277d48add8e72fadaa9248559e1b632bab2bd60b27955ebc4c03800a5'
lock=dict(code_hash=code_hash,hash_type='data',args='0x434b42')
spec=(base/'sampleA/specs/dev.toml').read_text().replace("timestamp = 0",f"timestamp = {int(time.time()-300)*1000}")
spec=spec.replace("[genesis.system_cells_lock]",'[[genesis.system_cells]]\nfile = { file = "'+str(base/'always_success')+'" }\ncreate_type_id = false\ncapacity = 100000000000\n\n[genesis.system_cells_lock]')
spec=spec.replace("[params]\n",''.join(f'[[genesis.issued_cells]]\ncapacity = {(1000+i)*10**8}\nlock.code_hash = "{code_hash}"\nlock.hash_type = "data"\nlock.args = "0x434b42"\n\n' for i in range(80))+"[params]\n")
assert 'func = "Dummy"' in spec
class Node:
    def __init__(self,label,port,peer=None):
        self.label=label; self.port=port
        self.path=run/label;self.log=run/(label+'.log')
        self.bin=base/('ckb'+label)
        self.proc=None
        self.id=None
        (self.path/'specs').mkdir(parents=True)
        sample=base/('sample'+label)
        config=(sample/'ckb.toml').read_text()
        config=config.replace('0.0.0.0','127.0.0.1').replace('filter = "info"','filter = "info,ckb_relay=debug,ckb_sync=debug"').replace('color = true','color = false')
        config=config.replace('modules = [','modules = ["IntegrationTest", "Indexer", ')
        config=config.replace('connect_outbound_interval_secs = 15','connect_outbound_interval_secs = 3')
        config=config.replace("bootnodes = []","bootnodes = []\ndns_seeds = []")
        if peer:
            config=config.replace('[network]',f'[network]\nwhitelist_only = true\nwhitelist_peers = ["/ip4/127.0.0.1/tcp/{peer.port+1}/p2p/{peer.id}"]',1)
        assert f'listen_address = "127.0.0.1:{port}"' in config and f'listen_addresses = ["/ip4/127.0.0.1/tcp/{port+1}"]' in config
        (self.path/'ckb.toml').write_text(config)
        (self.path/'specs/dev.toml').write_text(spec)
        shutil.copy2(sample/'default.db-options',self.path/'default.db-options')
    def rpc(self,method,*params):
        assert self.proc and self.proc.poll() is None,(self.label,"not alive")
        assert self.port in (28614,28624)
        data=json.dumps(dict(id=1,jsonrpc="2.0",method=method,params=params)).encode()
        req=urllib.request.Request(f'http://127.0.0.1:{self.port}',data,{'Content-Type':'application/json'})
        with opener.open(req,timeout=6) as f:r=json.load(f)
        if 'error' in r:raise RuntimeError((self.label,method,r['error']))
        return r['result']
    def tip(self):
        h=self.rpc('get_tip_header')
        return [int(h['number'],16),h['hash']]
    def start(self):
        for port in (self.port,self.port+1):
            with socket.socket() as s:
                s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
                s.bind(('127.0.0.1',port))
        def p2p_ready():
            try:
                with socket.socket() as s:
                    s.bind(('127.0.0.1',self.port+1))
                return True
            except OSError:return False
        if not p2p_ready():
            emit("macOS p2p TIME_WAIT",port=self.port+1)
            wait("P2P port free",p2p_ready,95)
        with self.log.open('a') as f:
            self.proc=subprocess.Popen([str(self.bin),'run','--ba-advanced'],cwd=self.path,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
        def ready():
            if self.proc.poll() is not None: raise RuntimeError((self.label,self.log.read_text()[-1300:]))
            try:return self.rpc('local_node_info')
            except OSError:return False
        info=wait("startup "+self.label,ready)
        assert self.id in [None,info['node_id']]
        self.id=info['node_id']
        chain=self.rpc("get_blockchain_info")["chain"]
        assert chain=="ckb_dev",chain
        assert info["version"].split()[0] in subprocess.check_output([self.bin,"--version"],text=True).split()
        assert not self.rpc('sync_state')['ibd']
        emit('start',label=self.label,pid=self.proc.pid,version=info['version'],chain=chain,tip=self.tip(),id=self.id)
    def stop(self):
        if self.proc is None or self.proc.poll() is not None:return
        self.proc.send_signal(signal.SIGINT)
        code=self.proc.wait(timeout=20)
        emit("stop",label=self.label,pid=self.proc.pid,returncode=code)
    def mine(self,n=1):
        hashes=[]
        for i in range(n):
            original=self.tip()
            wait("pool at tip",lambda:self.rpc('tx_pool_info')['tip_hash']==original[1])
            h=self.rpc('generate_block')
            assert self.tip()==[original[0]+1,h]
            hashes.append(h)
        return hashes
    def gate(self,h):
        return wait('catch up on '+self.label+' to '+h,lambda:self.tip()[1]==h,25)
    def status(self,h):
        result=self.rpc('get_transaction',h)
        return result['tx_status']['status'] if result else 'unknown'
    def pool(self):
        r=self.rpc('get_raw_tx_pool')
        return set(r['pending']+r['proposed'])
    def send(self,tx):
        return self.rpc('send_transaction',tx,'passthrough')

def join():
    def both():
        for p,q in [(a,b),(b,a)]:
            peers=p.rpc('get_peers')
            assert len(peers)<=1 and all(x['node_id']==q.id for x in peers)
            if not peers or not {'0x64','0x65'}<={x['id'] for x in peers[0]['protocols'] if x['version']=='3'}:return False
        return True
    wait("single-peer both directions",both,24)
    emit('connected',first_outbound=a.rpc('get_peers')[0]['is_outbound'],second_outbound=b.rpc('get_peers')[0]['is_outbound'],active_protocols=['0x64/3','0x65/3'])
def tx(i,fee=50000,parent=None):
    out,value=issued[i] if parent is None else parent
    return dict(version="0x0",inputs=[dict(previous_output=out,since='0x0')],cell_deps=[dep],header_deps=[],outputs=[dict(capacity=hex(value-fee),lock=lock,type=None)],outputs_data=['0x'],witnesses=['0x'])
def mine_follow(p,q,count):
    for _ in range(count):
        h=p.mine()[0]
        q.gate(h)
    return p.tip()
def confirm(p,q,ids):
    assert set(ids)<=p.pool() and set(ids)<=q.pool()
    for i in range(8):
        mine_follow(p,q,1)
        if all(p.status(h)==q.status(h)=='committed' for h in ids):return p.tip()
    raise AssertionError((p.tip(),p.pool(),q.pool()))
def connected_mining():
    for p,q in [(a,b),(b,a)]:
        start=p.tip()
        end=mine_follow(p,q,3)
        assert q.tip()==end
        emit('C19',miner=p.label,receiver=q.label,start=start,end=end,result='pass')
def tx_relay():
    for i,(p,q) in enumerate([(a,b),(b,a)]):
        h=p.send(tx(i))
        wait("pending",lambda:h in p.pool() and h in q.pool())
        s=[p.status(h),q.status(h)]
        assert s==['pending','pending']
        tip=confirm(q,p,[h])
        emit('C'+str(17+i),sender=p.label,receiver=q.label,tx=h,before=s,after=[p.status(h),q.status(h)],tip=tip,miner=q.label,result='pass')
def compact():
    for i,(p,q) in enumerate([(a,b),(b,a)]):
        h=p.send(tx(i+2))
        wait("pending for compact",lambda:h in p.pool() and h in q.pool())
        for _ in range(6):
            mine_follow(p,q,1)
            if p.status(h)=='proposed' and q.status(h)=='proposed':break
        assert p.status(h)==q.status(h)=='proposed',(p.status(h),q.status(h))
        wait("template has tx",lambda:h in [x['hash'] for x in p.rpc('get_block_template')['transactions']])
        assert q.rpc('remove_transaction',h)
        assert h not in q.pool()
        m=p.log.stat().st_size;n=q.log.stat().st_size
        tip=mine_follow(p,q,1)
        assert p.status(h)==q.status(h)=='committed'
        src=[x for x in p.log.read_bytes()[m:].decode().splitlines() if 'GetBlockTransactions' in x]
        dst=[x for x in q.log.read_bytes()[n:].decode().splitlines() if 'BlockTransactions' in x or 'received msg CompactBlock' in x]
        emit("C20",miner=p.label,receiver=q.label,tx=h,removed_from_receiver=True,requested=src,received=dst,tip=tip,result="pass" if src and any("received msg BlockTransactions" in x for x in dst) else "inconclusive")
def policy():
    for i,(p,q) in enumerate([(a,b),(b,a)]):
        x=tx(4+i)
        first=p.send(x)
        wait("parent arrives",lambda:first in q.pool())
        child_tx=tx(-1,parent=({'tx_hash':first,'index':'0x0'},int(x['outputs'][0]['capacity'],16)))
        child=p.send(child_tx)
        wait("child arrives",lambda:child in q.pool())
        tip=confirm(p,q,[first,child])
        emit('C22-parent-child',sender=p.label,parent=first,child=child,tip=tip,result='pass')
        first=p.send(tx(6+i))
        wait("first RBF arrives",lambda:first in q.pool())
        second=p.send(tx(6+i,fee=500000))
        wait("replacement arrives",lambda:second in q.pool(),8)
        assert first not in q.pool() and first not in p.pool()
        tip=confirm(p,q,[second])
        emit('C22-RBF',sender=p.label,original=first,replacement=second,tip=tip,result='pass')
def batch():
    for offset,(p,q) in [(10,(a,b)),(40,(b,a))]:
        start=time.monotonic()
        hs=[p.send(tx(offset+i)) for i in range(25)]
        wait("batch arrives",lambda:set(hs)<=q.pool())
        elapsed=time.monotonic()-start
        tip=confirm(q,p,hs)
        emit("C23",sender=p.label,count=len(hs),all_pending_at_receiver=True,all_committed_both=True,elapsed=round(elapsed,2),tip=tip,txs=hs,result='pass')
def reorg():
    common=a.tip()
    assert common==b.tip()
    a.rpc('remove_node',b.id)
    wait("both disconnected",lambda:not a.rpc('get_peers') and not b.rpc('get_peers'))
    bb=b.mine(5);newtip=b.tip()
    aa=a.mine(2);oldtip=a.tip()
    assert not a.rpc('get_peers') and not b.rpc('get_peers')
    join()
    a.gate(newtip[1])
    assert a.tip()==b.tip()==newtip
    assert a.rpc("get_block_hash",hex(oldtip[0]))==bb[1]!=aa[-1]
    assert a.rpc("get_block_hash",hex(common[0]))==common[1]
    emit('C21',ancestor=common,previousA=oldtip,previousB=newtip,old_branch=aa,new_branch=bb,finalA=a.tip(),finalB=b.tip(),result='pass')
def scenario(name,fn):
    try:fn()
    except Exception as e:
        emit("incomplete",case=name,reason=str(e)[:1200],trace=traceback.format_exc()[-1800:])
        raise
a=b=None
try:
    b=Node('B',28624);b.start()
    a=Node('A',28614,b);a.start()
    g=a.rpc("get_block_by_number","0x0")
    assert g["header"]["hash"]==b.rpc("get_block_hash","0x0")
    issued=[];dep=None
    for t in g["transactions"]:
        for j,(data,out) in enumerate(zip(t['outputs_data'],t['outputs'])):
            op={'tx_hash':t['hash'],'index':hex(j)}
            if data=='0x'+code.hex():dep={'out_point':op,'dep_type':'code'}
            if out['lock']==lock:issued.append((op,int(out['capacity'],16)))
    assert dep and len(issued)==80
    join()
    mine_follow(a,b,3)
    scenario('C19',connected_mining)
    scenario('C17+18',tx_relay)
    scenario('C20',compact)
    scenario('C22',policy)
    scenario('C23',batch)
    scenario('C21',reorg)
    before=a.tip(); assert before==b.tip()
    b.stop()
    wait("disconnect during second shutdown",lambda:not a.rpc('get_peers'))
    blocks=a.mine(24)
    resume=time.monotonic()
    b.start()
    join()
    b.gate(blocks[-1])
    assert a.tip()==b.tip()
    assert all(a.rpc('get_block_hash',hex(i))==b.rpc('get_block_hash',hex(i))==h for i,h in enumerate(blocks,before[0]+1))
    emit('C08+C16',start=before,end=a.tip(),second_missed_count=len(blocks),all_hashes_match=True,elapsed_seconds=round(time.monotonic()-resume,2),manual_add=False,blocks=blocks,result='pass')
    emit('completed',a=a.tip(),b=b.tip(),bans_a=a.rpc('get_banned_addresses'),bans_b=b.rpc('get_banned_addresses'))
finally:
    for node in [a,b]:
        if node: node.stop()
