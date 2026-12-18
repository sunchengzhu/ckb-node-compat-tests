"""Shared helpers for isolated two-binary cold-start tests only."""
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
import sys, hashlib, tomllib, json, re, time
root=Path(__file__).resolve().parent
base=root.parent.parent/'devnet'
s=(base/'compat.py').read_text()
for row in (base/'SHA256SUMS').read_text().splitlines()[:5]:
    sha,name=row.split()
    if name in ['ckbA','ckbB','always_success']:
        assert hashlib.sha256((base/name).read_bytes()).hexdigest()==sha
origin=sys.argv[1]
assert origin in ('A','B')
other='A' if origin=='B' else 'B'
start_port=int(sys.argv[2])
assert 31000<=start_port<31300
mode=sys.argv[3]
assert mode in ['whitelist','ordinary']
s=s.split('def connected_mining():')[0].replace('base=Path(__file__).resolve().parent','base=base').replace("run=base / datetime.datetime.now().strftime(\"run-%Y%m%d-%H%M%S\")","run=root / (origin+'-'+mode+datetime.datetime.now().strftime('-%Y%m%d-%H%M%S'))")
s=s.replace('time.time()-300','time.time()-52*3600')
s=s.replace("assert not self.rpc('sync_state')['ibd']","self.boot_state=self.rpc('sync_state')")
s=s.replace('assert self.port in (28614,28624)','assert self.port in (start_port, start_port+10)')
s=s.replace("config=(sample/'ckb.toml').read_text()","config=(sample/'ckb.toml').read_text()\n        config=re.sub(r'286[12]4',str(port),config)\n        config=re.sub(r'286[12]5',str(port+1),config)\n        config=config.replace('max_outbound_peers = 8','max_outbound_peers = 0')")
if mode=='ordinary':
    s=s.replace("'max_outbound_peers = 0'","'max_outbound_peers = 1'")
exec(compile(s,str(base/'compat.py'),'exec'))
shutil.copy2(sys.argv[0],run/'runner.py')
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
