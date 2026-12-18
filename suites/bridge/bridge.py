#!/usr/bin/env python3
"""Real isolated CKB Devnet round, using only three local loopback nodes, no private keys."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import json, subprocess, signal, time, os, urllib.request, datetime, hashlib, socket, traceback, re, shutil
import sys,tomllib
root=Path(__file__).resolve().parent
base=root.parent.parent/'devnet'
middle=sys.argv[1]
edge={'B':'A','A':'B'}[middle]
baseport=int(sys.argv[2])
assert 31500<=baseport<=31690
run=root / (datetime.datetime.now().strftime("run-%Y%m%d-%H%M%S")+"-middle"+middle)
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
    def __init__(self,label,ver,port,peer=None):
        self.ver=ver
        self.label=label; self.port=port
        self.path=run/label;self.log=run/(label+'.log')
        self.bin=base/('ckb'+ver)
        self.proc=None
        self.id=None
        (self.path/'specs').mkdir(parents=True)
        sample=base/('sample'+ver)
        config=(sample/'ckb.toml').read_text()
        config=config.replace('0.0.0.0','127.0.0.1').replace('filter = "info"','filter = "info,ckb_relay=debug,ckb_sync=debug"').replace('color = true','color = false')
        config=config.replace('modules = [','modules = ["IntegrationTest", "Indexer", ')
        config=config.replace('connect_outbound_interval_secs = 15','connect_outbound_interval_secs = 3')
        config=config.replace("bootnodes = []","bootnodes = []\ndns_seeds = []")
        old={'A':28614,'B':28624}[ver]
        config=config.replace(str(old),str(port)).replace(str(old+1),str(port+1))
        config=config.replace('max_outbound_peers = 8','max_outbound_peers = 0')
        config=config.replace('discovery_local_address = true','discovery_local_address = false')
        config=config.replace('"Discovery", ','').replace(', "HolePunching"','')
        if peer:
            config=config.replace('[network]',f'[network]\nwhitelist_only = true\nwhitelist_peers = ["/ip4/127.0.0.1/tcp/{peer.port+1}/p2p/{peer.id}"]',1)
        assert f'listen_address = "127.0.0.1:{port}"' in config and f'listen_addresses = ["/ip4/127.0.0.1/tcp/{port+1}"]' in config
        net=tomllib.loads(config)['network']
        assert not net['bootnodes'] and not net['dns_seeds'] and not net['max_outbound_peers']
        assert not net['discovery_local_address'] and 'Discovery' not in net['support_protocols']
        if peer:
            assert net['whitelist_only'] and len(net['whitelist_peers'])==1 and net['whitelist_peers'][0].endswith('/p2p/'+peer.id)
        else:assert not net.get('whitelist_only') and not net.get('whitelist_peers')
        (self.path/'ckb.toml').write_text(config)
        (self.path/'specs/dev.toml').write_text(spec)
        shutil.copy2(sample/'default.db-options',self.path/'default.db-options')
    def rpc(self,method,*params):
        assert self.proc and self.proc.poll() is None,(self.label,"not alive")
        assert 31500 <= self.port <= 31698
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

def tx(i,fee=50000,parent=None):
    out,value=issued[i] if parent is None else parent
    return dict(version="0x0",inputs=[dict(previous_output=out,since='0x0')],cell_deps=[dep],header_deps=[],outputs=[dict(capacity=hex(value-fee),lock=lock,type=None)],outputs_data=['0x'],witnesses=['0x'])
def topo(phase):
    def poll():
        out={}
        for p in nodes:
            peers=p.rpc('get_peers')
            target={b.id} if p is not b else {a.id,c.id}
            ids={x['node_id'] for x in peers}
            assert ids<=target and len(ids)==len(peers),(p.label,ids,target)
            if ids!=target:return False
            out[p.label]={}
            for x in peers:
                assert x['is_outbound']==(p is not b)
                if not {'0x64','0x65'}<={x['id'] for x in x['protocols'] if x['version']=='3'}:return False
                out[p.label][x['node_id']]={'out':x['is_outbound'],'version':x['version']}
        return out
    emit('peers',phase=phase,neighbors=wait('topology',poll),sync=3,relay=3)
def block():
    h=a.mine()[0]
    b.gate(h)
    c.gate(h)
    assert a.tip()==b.tip()==c.tip()
    vals=[p.rpc('get_block',h) for p in nodes]
    assert vals[0]==vals[1]==vals[2]
    d=hashlib.sha256(json.dumps(vals[0],sort_keys=True).encode()).hexdigest()
    emit('block',miner='A',tips=[p.tip() for p in nodes],digest=d,txs=[t['hash'] for t in vals[0]['transactions']][1:])
    topo('after '+h)
    return h
nodes=[]
try:
    b=Node('B',middle,baseport+2);nodes.append(b);b.start()
    a=Node('A',edge,baseport,b);nodes.append(a);a.start()
    wait("A to B",lambda:len(b.rpc('get_peers'))==1 and b.rpc('get_peers')[0]['node_id']==a.id)
    c=Node('C',edge,baseport+4,b);nodes.append(c);c.start()
    nodes=[a,b,c]
    assert len({p.id for p in nodes})==3
    topo('start')
    g=a.rpc('get_block_by_number','0x0')
    assert g==b.rpc('get_block_by_number','0x0')==c.rpc('get_block_by_number','0x0')
    issued=[];dep=None
    for t in g['transactions']:
        for j,(data,out) in enumerate(zip(t['outputs_data'],t['outputs'])):
            op={'tx_hash':t['hash'],'index':hex(j)}
            if data=='0x'+code.hex():dep={'out_point':op,'dep_type':'code'}
            if out['lock']==lock:issued.append((op,int(out['capacity'],16)))
    assert dep and len(issued)==80
    for _ in range(3):block()
    for phase,inputs in [('ordinary',range(12)),('compact_repair',[12])]:
        assert all(not p.pool() for p in nodes)
        hashes=[a.send(tx(i)) for i in inputs]
        assert len(set(hashes))==len(hashes)
        wait('A to B to C tx relay',lambda:all(set(hashes)<=p.pool() for p in nodes))
        views={p.label:[p.status(h) for h in hashes] for p in nodes}
        assert all(s=='pending' for arr in views.values() for s in arr)
        for h in hashes:
            txs=[p.rpc('get_transaction',h)['transaction'] for p in nodes]
            assert txs[0]==txs[1]==txs[2]
        emit('tx',phase=phase,submit_only='A',hashes=hashes,status=views)
        topo(phase)
        if phase=='compact_repair':
            h=hashes[0]
            for _ in range(5):
                block()
                if all(p.status(h)=='proposed' for p in nodes):break
            assert all(p.status(h)=='proposed' for p in nodes)
            wait('ready for commitment',lambda:h in [x['hash'] for x in a.rpc('get_block_template')['transactions']])
            for p in (b,c):assert p.rpc('remove_transaction',h)
            assert h in a.pool() and h not in b.pool() and h not in c.pool()
            emit('missing',tx=h,removed_from=['B','C'])
        for _ in range(7):
            last=block()
            if all(p.status(h)=='committed' for h in hashes for p in nodes):break
        locations={}
        for h in hashes:
            txs=[p.rpc('get_transaction',h) for p in nodes]
            assert all(t['tx_status']['status']=='committed' for t in txs)
            assert txs[0]['transaction']==txs[1]['transaction']==txs[2]['transaction']
            loc=[t['tx_status']['block_hash'] for t in txs]
            assert loc[0]==loc[1]==loc[2]
            locations[h]=loc[0]
        emit('committed',phase=phase,all_three_match=locations)
    bans={p.label:p.rpc('get_banned_addresses') for p in nodes}
    assert not any(bans.values())
    emit('complete',path=[p.ver for p in nodes],tip=a.tip(),bans=bans)
finally:
    for p in reversed(nodes):p.stop()
