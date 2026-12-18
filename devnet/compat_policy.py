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
spec=spec.replace("[params]\n",''.join(f'[[genesis.issued_cells]]\ncapacity = {(200000+i if i>=78 else 1000+i)*10**8}\nlock.code_hash = "{code_hash}"\nlock.hash_type = "data"\nlock.args = "0x434b42"\n\n' for i in range(80))+"[params]\n")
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
        config=(sample/'ckb.toml').read_text().replace('28614','28814').replace('28615','28815').replace('28624','28824').replace('28625','28825')
        if self.label=='B':config=config.replace('min_fee_rate = 1_000','min_fee_rate = 10_000').replace('min_rbf_rate = 1_500','min_rbf_rate = 15_000')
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
        assert self.port in (28814,28824)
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
a=b=None
try:
    b=Node('B',28824);b.start()
    a=Node('A',28814);a.start()
    a.rpc('add_node',b.id,'/ip4/127.0.0.1/tcp/28825')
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
    mine_follow(b,a,4)
    for ix,(p,q) in enumerate([(a,b),(b,a)]):
        large=tx(ix+78,fee=2000000)
        payload=hashlib.shake_256(('CKB compatibility payload '+str(ix)).encode()).digest(128*1024)
        large['outputs_data']=['0x'+payload.hex()]
        txid=p.send(large)
        wait('large transaction relayed',lambda:txid in q.pool())
        assert txid in p.pool()
        for _ in range(8):
            mine_follow(p,q,1)
            if p.status(txid)==q.status(txid)=='proposed':break
        assert p.status(txid)==q.status(txid)=='proposed'
        wait('large tx in template',lambda:txid in [x['hash'] for x in p.rpc('get_block_template')['transactions']])
        assert q.rpc('remove_transaction',txid)
        assert txid not in q.pool()
        m=p.log.stat().st_size
        n=q.log.stat().st_size
        tip=mine_follow(p,q,1)
        assert p.status(txid)==q.status(txid)=='committed'
        left=p.rpc('get_block',tip[1])
        right=q.rpc('get_block',tip[1])
        assert left==right
        assert len(left['transactions'])==2
        t=right['transactions'][1]
        assert t['hash']==txid and t['outputs_data']==large['outputs_data']
        raw=p.rpc('get_block',tip[1],'0x0')
        assert raw==q.rpc('get_block',tip[1],'0x0') and isinstance(raw,str)
        src=[x for x in p.log.read_bytes()[m:].decode().splitlines() if 'received msg GetBlockTransactions' in x]
        dst=[x for x in q.log.read_bytes()[n:].decode().splitlines() if 'received msg BlockTransactions' in x or 'received msg CompactBlock' in x]
        emit('C14',miner=p.label,receiver=q.label,tip=tip,payload_bytes=len(payload),sha256=hashlib.sha256(payload).hexdigest(),block_bytes=len(bytes.fromhex(raw[2:])),raw_blocks_match=True,tx=txid,txs_excluding_cellbase=1,requested=src,received=dst,result='pass')
    rates=[int(p.rpc('tx_pool_info')['min_fee_rate'],16) for p in [a,b]]
    assert rates==[1000,10000],rates
    small=tx(0,1000)
    try:
        b.rpc('test_tx_pool_accept',small,'passthrough')
        raise AssertionError('higher minimum did not reject small fee')
    except RuntimeError as error:
        rejection=str(error)[:460]
        assert "fee" in rejection.lower(),rejection
    h=a.send(small)
    wait("A accepted",lambda:h in a.pool())
    time.sleep(1.2)
    assert h not in b.pool()
    before=b.status(h)
    for _ in range(7):
        mine_follow(a,b,1)
        if a.status(h)==b.status(h)=='committed':break
    assert a.status(h)==b.status(h)=='committed'
    emit('C22-different-fee-policy',min_rates=rates,rejection=rejection,sender='A',tx=h,second_before=before,after='committed',tip=b.tip(),result='pass')
    seen=set()
    for i in range(6):
        p,q=(a,b) if i%2==0 else (b,a)
        ids=[p.send(tx(x)) for x in range(i*10+1,i*10+11)]
        wait('all 10 relayed',lambda:set(ids)<=q.pool())
        assert not seen.intersection(ids)
        seen.update(ids)
        tip=confirm(q,p,ids)
        emit('C23-continued',batch=i+1,sender=p.label,txs=ids,tip=tip,result='pass')
    assert len(seen)==60 and all(a.status(h)==b.status(h)=='committed' for h in seen)
    assert not a.rpc('get_banned_addresses') and not b.rpc('get_banned_addresses')
    assert a.tip()==b.tip()
    emit('completed',all_committed=len(seen),bans=[],tip=a.tip())
finally:
    for n in (a,b):
        if n:n.stop()
