#!/usr/bin/env python3
"""Short branch via A first. D connects to the stronger B while A remains connected. No direct A/B link."""
import sys,os,hashlib,shutil,time,traceback
import multi as m
rx,first,second,port=sys.argv[1:]
port=int(port)
assert all(v in m.versions for v in (rx,first,second))
m.run=m.root/f'fork-{rx}-{first}-{second}-{port}'
m.run.mkdir()
shutil.copyfile(__file__,m.run/'fork.py')
shutil.copyfile(m.__file__,m.run/'multi.py')
m.emit('fork_case',receiver=rx,A=first,B=second,ports=port,seed=m.seed.name,target=m.target)
a,b,d=nodes=[m.Node(n,v,port+i*2,seeded=True) for i,(n,v) in enumerate([('A',first),('B',second),('D',rx)])]
def consistent():
    return all(n.tip()==b.tip() and (n.ask('get_indexer_tip') or {}).get('block_hash')==b.tip()[1] for n in nodes)
def check(step):
    assert d.peercheck(a,b) and a.peercheck(d) and b.peercheck(d)
    assert all(not n.ask('get_banned_addresses') for n in nodes)
    m.wait(f'{step} indexes',consistent,60)
    digest={}
    for i in range(m.target,b.tip()[0]+1):
        blocks=[n.ask('get_block_by_number',hex(i),'0x0') for n in nodes]
        assert len(set(blocks))==1 and blocks[0] is not None
        digest[i]=hashlib.sha256(bytes.fromhex(blocks[0][2:])).hexdigest()
    m.emit(step,snapshot=m.snap(nodes),identical=digest)
try:
    for n in nodes:n.start()
    m.ids={n.name:n.id for n in nodes}
    assert len(set(m.ids.values()))==3
    d.ask('add_node',a.id,f'/ip4/127.0.0.1/tcp/{a.port+1}')
    m.wait('first link',lambda:d.peercheck(a) and a.peercheck(d))
    short=[]
    for _ in range(2):
        short.append(a.mine())
        m.wait('accepted A',lambda:d.tip()==a.tip())
    m.wait('indexed A',lambda:(d.ask('get_indexer_tip') or {}).get('block_hash')==short[-1])
    assert not b.ask('get_peers')
    strong=[b.mine() for _ in range(4)]
    assert short[0]!=strong[0] and a.tip()==d.tip()==[m.target+2,short[-1]] and b.tip()==[m.target+4,strong[-1]]
    assert a.ask('get_header',short[0])['parent_hash']==b.ask('get_header',strong[0])['parent_hash']==m.hash0
    assert d.peercheck(a) and a.peercheck(d) and not b.ask('get_peers')
    m.emit('split',short=short,strong=strong,snapshot=m.snap(nodes))
    t=time.monotonic()
    d.ask('add_node',b.id,f'/ip4/127.0.0.1/tcp/{b.port+1}')
    m.wait('mixed',lambda:d.peercheck(a,b) and a.peercheck(d) and b.peercheck(d))
    m.wait('D reorg',lambda:d.tip()==[m.target+4,strong[-1]],100)
    m.emit('D_switched',seconds=round(time.monotonic()-t,3),snapshot=m.snap(nodes))
    m.wait('A reorg via D',lambda:a.tip()==[m.target+4,strong[-1]],100)
    m.emit('A_switched',seconds=round(time.monotonic()-t,3))
    assert all(n.ask('get_block_hash',hex(m.target+1))==strong[0] for n in nodes)
    check('rejoined')
    for miner in [a,b,d]:
        h=miner.mine()
        m.wait('all three advancing',lambda:all(x.tip()[1]==h for x in nodes),60)
        m.emit('follow',miner=miner.name,tip=miner.tip())
    check('pass')
except BaseException:
    m.emit('error',trace=traceback.format_exc())
    raise
finally:
    for n in (d,a,b):
        try:n.stop()
        except Exception:m.emit('cleanup_error',node=n.name,trace=traceback.format_exc())
