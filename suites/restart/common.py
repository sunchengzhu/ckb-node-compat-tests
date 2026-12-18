#!/usr/bin/env python3
"""Real isolated CKB Devnet round, using only two local loopback nodes, no private keys."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import json, subprocess, signal, time, os, urllib.request, datetime, hashlib, socket, traceback, re, shutil
import sys, tomllib, concurrent.futures, http.client, threading
root=Path(__file__).resolve().parent
base=root.parent.parent/'devnet'
os.umask(0o077)
os.environ.update(RAYON_NUM_THREADS='2',TOKIO_WORKER_THREADS='2')
origin,other,port,action=sys.argv[1:5]
target=int(sys.argv[5]) if len(sys.argv)==6 else 12048
assert 12048<=target<=100048 and target%2000==48
assert origin in ('A','B') and other in ('A','B') and action in ('kill','normal','clean')
start_port=int(port)
mode='whitelist'
assert 33000<=start_port<=35988
for row in (base/'SHA256SUMS').read_text().splitlines()[:5]:
    sha,name=row.split()
    if name in ['ckbA','ckbB','always_success']:
        assert hashlib.sha256((base/name).read_bytes()).hexdigest()==sha

run=root / (origin+'-'+other+'-'+action+datetime.datetime.now().strftime('-%Y%m%d-%H%M%S'))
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
spec=(base/'sampleA/specs/dev.toml').read_text().replace("timestamp = 0",f"timestamp = {int(time.time()-120*3600-(target-12048)*16)*1000}")
spec=spec.replace("[genesis.system_cells_lock]",'[[genesis.system_cells]]\nfile = { file = "'+str(base/'always_success')+'" }\ncreate_type_id = false\ncapacity = 100000000000\n\n[genesis.system_cells_lock]')
spec=spec.replace("[params]\n",''.join(f'[[genesis.issued_cells]]\ncapacity = {(1000+i)*10**8}\nlock.code_hash = "{code_hash}"\nlock.hash_type = "data"\nlock.args = "0x434b42"\n\n' for i in range(80))+"[params]\n")
assert 'func = "Dummy"' in spec
class Node:
    def __init__(self,label,port,peer=None):
        self.label=label; self.port=port
        self.role='source' if peer is None else 'receiver'
        self.path=run/self.role;self.log=run/(self.role+'.log')
        self.bin=base/('ckb'+label)
        self.proc=None
        self.local=threading.local()
        self.id=None
        (self.path/'specs').mkdir(parents=True)
        sample=base/('sample'+label)
        config=(sample/'ckb.toml').read_text()
        config=re.sub(r'286[12]4',str(port),config)
        config=re.sub(r'286[12]5',str(port+1),config)
        config=config.replace('max_outbound_peers = 8','max_outbound_peers = 0')
        config=config.replace('0.0.0.0','127.0.0.1').replace('filter = "info"','filter = "info,ckb_relay=debug,ckb_sync=debug"').replace('color = true','color = false')
        config=config.replace('[rpc]','[rpc]\nthreads = 2',1)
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
        assert self.port in (start_port, start_port+10)
        data=json.dumps(dict(id=1,jsonrpc="2.0",method=method,params=params)).encode()
        conn=getattr(self.local,'conn',None)
        if conn is None or self.local.pid!=self.proc.pid:
            if conn:conn.close()
            self.local.conn=conn=http.client.HTTPConnection('127.0.0.1',self.port,timeout=10)
            self.local.pid=self.proc.pid
        try:
            conn.request('POST','/',body=data,headers={'Content-Type':'application/json'})
            with conn.getresponse() as f:r=json.load(f)
        except (OSError,http.client.HTTPException):
            conn.close()
            self.local.conn=None
            raise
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
        info=wait("startup "+self.label,ready,60)
        assert self.id in [None,info['node_id']]
        self.id=info['node_id']
        chain=self.rpc("get_blockchain_info")["chain"]
        assert chain=="ckb_dev",chain
        assert info["version"].split()[0] in subprocess.check_output([self.bin,"--version"],text=True).split()
        self.boot_state=self.rpc('sync_state')
        emit('start',role=self.role,label=self.label,pid=self.proc.pid,version=info['version'],chain=chain,tip=self.tip(),id=self.id)
    def stop(self):
        if self.proc is None or self.proc.poll() is not None:return
        self.proc.send_signal(signal.SIGINT)
        code=self.proc.wait(timeout=50)
        emit("stop",role=self.role,label=self.label,pid=self.proc.pid,returncode=code)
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
def setup(label,port,peer=None):
    p=Node(label,port,peer)
    config=tomllib.loads((p.path/'ckb.toml').read_text())
    n=config['network']
    assert not n['bootnodes'] and not n['dns_seeds'] and n['max_outbound_peers']==(1 if mode=='ordinary' else 0)
    assert n['listen_addresses']==[f'/ip4/127.0.0.1/tcp/{port+1}'] and config['rpc']['listen_address']==f'127.0.0.1:{port}'
    if peer:assert n['whitelist_only'] and len(n['whitelist_peers'])==1 and n['whitelist_peers'][0].endswith(peer.id)
    else:assert not n.get('whitelist_only')
    assert not (p.path/'data').exists()
    return p
def issued_cells(p):
    global issued,dep
    issued=[];dep=None
    g=p.rpc('get_block_by_number','0x0')
    for t in g["transactions"]:
        for j,(data,out) in enumerate(zip(t['outputs_data'],t['outputs'])):
            op={'tx_hash':t['hash'],'index':hex(j)}
            if data=='0x'+code.hex():dep={'out_point':op,'dep_type':'code'}
            if out['lock']==lock:issued.append((op,int(out['capacity'],16)))
    assert dep and len(issued)==80
def build(p,amount,old_count):
    hashes=[p.tip()[1]]
    genesis=int(p.rpc('get_tip_header')['timestamp'],16)
    for i in range(1,amount+1):
        template=p.rpc('get_block_template')
        if template['parent_hash']!=hashes[-1]:
            template=wait('template',lambda: (t if (t:=p.rpc('get_block_template'))['parent_hash']==hashes[-1] else False))
        if i<=old_count:template['current_time']=hex(genesis+i*16000)
        h=p.rpc('generate_block_with_template',template)
        hashes.append(h)
        if i in [1,2,old_count,old_count+1,amount] or i%500==0:
            emit('build',source=p.label,tip=p.tip(),ibd=p.rpc('sync_state')['ibd'],ts=int(p.rpc('get_tip_header')['timestamp'],16))
    return hashes
