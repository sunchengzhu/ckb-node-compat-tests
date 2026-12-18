import common as c
from common import *
p=q=None
testdir=run
c.spec=re.sub(r"^timestamp = [0-9]+", 'timestamp = '+str(int(time.time()-300)*1000),spec,count=1,flags=re.M)
def setup_in_dir(folder,label,port):
    c.run=testdir/folder
    c.run.mkdir()
    try:
        n=c.setup(label,port)
        f=n.path/'ckb.toml'
        f.write_text(f.read_text().replace('ckb_sync=debug','ckb_sync=debug,ckb_network::network=debug'))
        return n
    finally:c.run=testdir
def negotiated(n):
    ps=n.rpc('get_peers')
    assert len(ps)==1
    return {int(k['id'],16):k['version'] for k in ps[0]['protocols']}
def supports(n):
    return {int(k['id'],16):k['name'] for k in n.rpc('local_node_info')['protocols']}
try:
    p=setup_in_dir('listener',sys.argv[4],start_port)
    p.start()
    q=setup_in_dir('dialer',origin,start_port+10)
    q.start()
    assert not q.rpc('get_peers') and not p.rpc('get_peers')
    q.rpc('add_node',p.id,f'/ip4/127.0.0.1/tcp/{p.port+1}')
    def complete():
        return all(n.rpc('get_peers') and {100,101}.issubset(negotiated(n)) for n in (p,q))
    wait('negotiated',complete)
    time.sleep(.35)
    assert p.rpc('get_peers')[0]['node_id']==q.id and q.rpc('get_peers')[0]['node_id']==p.id
    assert q.rpc('get_peers')[0]['is_outbound'] and not p.rpc('get_peers')[0]['is_outbound']
    blocks=[mine_follow(p,q,2),mine_follow(q,p,2)]
    a,b=negotiated(p),negotiated(q)
    emit('protocol',dialer=q.label,listener=p.label,advertised_dialer=supports(q),advertised_listener=supports(p),selected_dialer=b,selected_listener=a,heads=blocks,log_error=[n.label for n in (p,q) if 'proto_name=Some("/ckb/alt")' in n.log.read_text()])
    assert all(n[100]==n[101]=='3' for n in (a,b))
    assert p.tip()==q.tip() and not any(n.rpc('get_banned_addresses') for n in (p,q))
finally:
    if q:q.stop()
    if p:p.stop()
