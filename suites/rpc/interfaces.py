"""Compare two local Devnet RPC endpoints. Save observations in the local run only."""
import os,sys,hashlib,subprocess,tomllib
from pathlib import Path
if not __debug__:
    raise SystemExit("Run with assertions enabled (no -O or PYTHONOPTIMIZE).")
here=Path(__file__).resolve().parent
os.chdir(here)
os.environ['RAYON_NUM_THREADS']=os.environ['TOKIO_WORKER_THREADS']='2'
os.umask(0o077)
SUB=int(sys.argv[1]) if len(sys.argv)>1 else 36000
assert 36000<=SUB<37950
root=here.parents[1]/'devnet'
body=(root/'compat.py').read_bytes()
helper=body.decode().split('def connected_mining():')[0]
helper=helper.replace('base=Path(__file__).resolve().parent','base=root').replace('run=base /','run=here /').replace('in (28614,28624)','in (SUB,SUB+10)')
helper=helper.replace("config=(sample/'ckb.toml').read_text()", """config=(sample/'ckb.toml').read_text().replace('28614',str(SUB)).replace('28615',str(SUB+1)).replace('28624',str(SUB+10)).replace('28625',str(SUB+11)).replace('max_outbound_peers = 8','max_outbound_peers = 0')
        config=config.replace('# tcp_listen_address = "127.0.0.1:18114"',f'tcp_listen_address = "127.0.0.1:{port+2}"')""")
helper=helper.replace('connect_outbound_interval_secs = 3','connect_outbound_interval_secs = 8')
exec(compile(helper,str(root/'compat.py'),'exec'))
def start(p):
    conf=tomllib.loads((p.path/'ckb.toml').read_text())
    assert conf['network']['dns_seeds']==conf['network']['bootnodes']==[]
    assert conf['network']['max_outbound_peers']==0
    assert conf['rpc']['tcp_listen_address']==f'127.0.0.1:{p.port+2}'
    with socket.socket() as c:c.bind(('127.0.0.1',p.port+2))
    emit('rpc_modules', label=p.label, modules=conf['rpc']['modules'])
    p.start()
def endpoint(p,m,*args):
    try:return {'result':p.rpc(m,*args)}
    except RuntimeError as ex:
        label,method,error=ex.args[0]
        assert label==p.label and method==m
        return {'error':error['code'],'message':error['message'][:240]}
def topic(p,t,watch):
    con=socket.create_connection(('127.0.0.1',p.port+2),timeout=3)
    f=con.makefile('rwb')
    f.write((json.dumps({'jsonrpc':'2.0','method':'subscribe','params':[t],'id':1})+'\n').encode());f.flush()
    reply=json.loads(f.readline())
    row={'subscribed':'result' in reply}
    if row['subscribed']:watch.append((p,t,con,f,reply['result']))
    else:
        row['error']=reply['error']['code']; f.close(); con.close()
    return row
def interfaces():
    watch=[]; out={}; others={}
    for p in [a,b]:
        out[p.label]={t:topic(p,t,watch) for t in ['new_tip_header','log']}
    tip=mine_follow(b,a,1)
    for p,t,c,f,sid in watch:
        row=out[p.label][t]
        try:
            raw=json.loads(f.readline()); assert raw['params']['subscription']==sid
            payload=raw['params']['result']
            if isinstance(payload,str):payload=json.loads(payload)
            row['fields']=sorted(payload)
            if t=='new_tip_header':row['matched']=payload['hash']==tip[1]
        except Exception as e:row['receive_error']=type(e).__name__
        finally:f.close(); c.close()
    emit('subscribe',rows=out)
    for p in [a,b]:
        detail=[]
        for param in [[],[0],[4],[31]]:
            record=endpoint(p,'get_overview',*param)
            if 'result' in record:record={'keys':sorted(record['result'])}
            detail.append({'arg':param,**record})
        others[p.label] = detail
    emit('interfaces',rows=others)
    assert all(row['new_tip_header'].get('matched') for row in out.values())


def compare_cell(op, state):
    pair = [p.rpc('get_live_cell', op, True, True) for p in (a, b)]
    left, right = pair
    assert left['status'] == right['status'] and left['cell'] == right['cell']
    fields = {}
    for p, data in zip((a,b), pair):
        fields[p.label] = {
            'block_hash': 'missing' if 'block_hash' not in data else
                          'null' if data['block_hash'] is None else 'present',
            'unknown_to_minimal_model': sorted(data.keys() - {'cell','status'}),
        }
    emit('cell', state=state, status=left['status'], fields=fields)
    return left['status']


a = b = None
try:
    b = Node('B', SUB + 10)
    start(b)
    a = Node('A', SUB, b)
    start(a)
    join()
    genesis = a.rpc('get_block_by_number','0x0')
    assert genesis['header']['hash'] == b.rpc('get_block_hash','0x0')
    issued = []
    dep = None
    for entry in genesis['transactions']:
        for idx, (data, out) in enumerate(zip(entry['outputs_data'], entry['outputs'])):
            op = {'tx_hash':entry['hash'], 'index':hex(idx)}
            if data == '0x'+code.hex():
                dep = {'out_point':op, 'dep_type':'code'}
            if out['lock'] == lock:
                issued.append((op,int(out['capacity'],16)))
    assert issued and dep
    interfaces()
    for index, (sender,receiver) in enumerate(((a,b), (b,a))):
        h = sender.send(tx(index))
        wait('both pools', lambda: h in a.pool() and h in b.pool())
        output = {'tx_hash':h,'index':'0x0'}
        assert compare_cell(output, 'pool') == 'live'
        confirm(receiver, sender, [h])
        assert compare_cell(output, 'on_chain') == 'live'
        assert compare_cell(issued[index][0], 'spent') != 'live'
    emit('done', equal_tip=a.tip() == b.tip())
finally:
    try:
        if a:
            a.stop()
    finally:
        if b:
            b.stop()
