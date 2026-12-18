#!/usr/bin/env python3
"""Real isolated CKB Devnet round, using only three local loopback nodes, no private keys."""
from pathlib import Path
import json, subprocess, signal, time, os, urllib.request, datetime, hashlib, socket, traceback, re, shutil
import sys,tomllib
os.umask(0o077)
os.environ.update(TOKIO_WORKER_THREADS="2",RAYON_NUM_THREADS="2")
root=Path(__file__).resolve().parent
base=root.parent.parent/'devnet'
if not __debug__:
    raise SystemExit('Run with Python assertions enabled')
for name in ['ckbA','ckbB','always_success']:
    assert hashlib.sha256((base/name).read_bytes()).hexdigest()+'  '+name in (base/'SHA256SUMS').read_text().splitlines()
def build_name(slot):
    text=subprocess.check_output([str(base/('ckb'+slot)), '--version'],text=True).strip()
    return text.removeprefix('ckb ').split()[0]
middle=sys.argv[1]
assert len(sys.argv)==6 and all(label in ('A','B') for label in (middle,sys.argv[3],sys.argv[4]))
assert sys.argv[5] in ('after','overlap')
baseport=int(sys.argv[2])
assert 45000<=baseport<=47000
run=root / (str(baseport)+"-origin"+sys.argv[3]+"-receiver"+middle)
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
assert code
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
        config=config.replace('0.0.0.0','127.0.0.1').replace('filter = "info"','filter = "info,ckb_relay=debug,ckb_sync=debug,ckb_network::network=debug"').replace('color = true','color = false')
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
        assert 45000 <= self.port <= 47005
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
        assert info['version'].removeprefix('ckb ').split()[0] == build_name(self.ver)
        assert not self.rpc('sync_state')['ibd']
        emit('start',label=self.label,slot=self.ver,pid=self.proc.pid,version=info['version'],chain=chain,tip=self.tip(),id=self.id)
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
import threading
class Link:
    """Loopback TCP link with controllable latency, no inspection of P2P payloads."""
    def __init__(self,port,target):
        self.port=port
        self.s=socket.socket();self.s.bind(('127.0.0.1',port));self.s.listen(1)
        self.done=threading.Event();self.down=threading.Event();self.up=threading.Event()
        self.down.set();self.up.set()
        self.conns=[]
        def route():
            p,addr=self.s.accept()
            assert addr[0]=='127.0.0.1'
            q=socket.create_connection(('127.0.0.1',target.port+1))
            self.conns=[p,q]
            for x,y,gate in [(p,q,self.up),(q,p,self.down)]:
                threading.Thread(target=self.forward,args=(x,y,gate),daemon=True).start()
        threading.Thread(target=route,daemon=True).start()
    def forward(self,x,y,gate):
        try:
            while not self.done.is_set():
                data=x.recv(65536)
                if not data:break
                gate.wait(30)
                if self.done.is_set() or not gate.is_set():break
                y.sendall(data)
        except OSError:pass
        finally:self.close()
    def close(self):
        self.done.set();self.up.set();self.down.set()
        for p in [self.s]+self.conns:
            try:p.shutdown(socket.SHUT_RDWR)
            except OSError:pass
            p.close()
def connected(p,others):
    peers=p.rpc('get_peers')
    return {n.id for n in others}=={i['node_id'] for i in peers} and all({'0x64','0x65'}<={k['id'] for k in i['protocols'] if k.get('version')} for i in peers)
def block(miner):
    h=miner.mine()[0]
    for p in nodes:p.gate(h)
    assert len({p.rpc('get_block',h,'0x0') for p in nodes})==1
    return h
def ls(p):return p.log.read_text()[mark[p.label]:]
def checkfinal(last):
    idx=[p.rpc('get_indexer_tip') for p in nodes]
    return idx if all(k and k['block_hash']==last for k in idx) else None
nodes=[];links=[]
try:
    origin,other = sys.argv[3:5]
    assert origin in ['A','B'] and other in ['A','B']
    overlap='overlap' in sys.argv
    emit('params',origin=origin,receiver=middle,alternate=other,overlap=overlap)
    a=Node('A',origin,baseport)
    b=Node('B',middle,baseport+2)
    c=Node('C',other,baseport+4)
    nodes=[a,b,c]
    for p in nodes:p.start()
    ab=Link(baseport+6,a);links.append(ab)
    cb=Link(baseport+7,c);links.append(cb)
    c.rpc('add_node',a.id,f'/ip4/127.0.0.1/tcp/{a.port+1}')
    wait('first pair',lambda:connected(a,[c]))
    b.rpc('add_node',a.id,f'/ip4/127.0.0.1/tcp/{ab.port}')
    wait('receiver to first',lambda:connected(b,[a]))
    b.rpc('add_node',c.id,f'/ip4/127.0.0.1/tcp/{cb.port}')
    wait('all three',lambda:all(connected(p,[q for q in nodes if q is not p]) for p in nodes))
    def session(peer):
        pattern=r'SessionOpen\(SessionId\((\d+)\), [^\n]*?/p2p/'+re.escape(peer.id)+r'\)'
        match=re.search(pattern,b.log.read_text())
        return f'SessionId({match[1]})' if match else None
    first_sid=wait('first session',lambda:session(a))
    other_sid=wait('alternate session',lambda:session(c))
    assert first_sid!=other_sid
    emit('triangle',first_sid=first_sid,other_sid=other_sid,peers={p.label:len(p.rpc('get_peers')) for p in nodes})
    g=a.rpc('get_block_by_number','0x0')
    assert g==b.rpc('get_block_by_number','0x0')==c.rpc('get_block_by_number','0x0')
    issued=[];dep=None
    for t in g['transactions']:
        for j,(data,out) in enumerate(zip(t['outputs_data'],t['outputs'])):
            op={'tx_hash':t['hash'],'index':hex(j)}
            if data=='0x'+code.hex():dep={'out_point':op,'dep_type':'code'}
            if out['lock']==lock:issued.append((op,int(out['capacity'],16)))
    assert dep and len(issued)==80
    for _ in range(3):block(a)
    h=a.send(tx(0,fee=baseport+50000))
    wait('in all pools',lambda:all(h in p.pool() for p in nodes))
    for _ in range(5):
        block(a)
        if all(p.status(h)=='proposed' for p in nodes):break
    assert all(p.status(h)=='proposed' for p in nodes)
    wait('ready for commitment',lambda:h in [x['hash'] for x in a.rpc('get_block_template')['transactions']])
    assert b.rpc('remove_transaction',h) and h not in b.pool() and h in c.pool()
    old=b.tip()
    time.sleep(.15)
    mark={p.label:len(p.log.read_text()) for p in nodes}
    emit('ready',tx=h,previous_tip=old,mark=mark)
    cb.down.clear()
    ab.up.clear()
    target=a.mine()[0]
    wait('missing tx',lambda:f'block reconstruction failed, block hash: Byte32({target}), missing: 1' in ls(b),6)
    ab.down.clear();ab.up.set()
    wait('request reached A',lambda:'received msg GetBlockTransactions' in ls(a),4)
    c.gate(target)
    assert b.tip()==old and h not in b.pool() and 'received msg BlockTransactions' not in ls(b)
    emit('requested',tx=h,target=target,receiver_tip=b.tip(),alternate_tip=c.tip())
    if overlap:
        cb.up.clear()
        cb.down.set()
        wait('second compact',lambda:f'received msg CompactBlock from {other_sid}' in ls(b),5)
        assert b.tip()==old and 'received msg BlockTransactions' not in ls(b)
        emit('both_announced',tip=b.tip())
    started=time.monotonic()
    ab.close()
    wait('A-B lost',lambda:connected(b,[c]) and connected(a,[c]) and connected(c,[a,b]))
    assert b.tip()==old
    emit('cut',remaining=c.ver,tip=b.tip())
    cb.down.set();cb.up.set()
    wait('automatic recovery',lambda:b.tip()[1]==target,55)
    elapsed=round(time.monotonic()-started,3)
    raw=[p.rpc('get_block',target,'0x0') for p in nodes]
    assert raw[0] and raw[0]==raw[1]==raw[2]
    assert all(p.status(h)=='committed' and p.rpc('get_transaction',h)['tx_status']['block_hash']==target for p in nodes)
    repaired='received msg GetBlockTransactions' in ls(c) and f'received msg BlockTransactions from {other_sid}' in ls(b) and f'finish block reconstruction, block hash: Byte32({target})' in ls(b)
    full=f'respond_block {old[0]+1} Byte32({target})' in ls(c) and f'BlockProcess received block {old[0]+1} Byte32({target})' in ls(b)
    emit('restored',source=c.ver,target=target,sec=elapsed,tx=h,repaired=repaired,full=full,sha=hashlib.sha256(raw[0].encode()).hexdigest())
    assert repaired or full
    assert connected(b,[c])
    follow=[block(c),block(c),block(c)]
    idx=wait('indexers',lambda:checkfinal(follow[-1]))
    bans=[len(p.rpc('get_banned_addresses')) for p in nodes]
    assert bans==[0,0,0] and connected(b,[c]) and connected(a,[c])
    emit('done',follow=follow,tip=b.tip(),index=idx,bans=bans)
finally:
    for link in links:link.close()
    for p in reversed(nodes):p.stop()
