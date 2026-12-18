#!/usr/bin/env python3
"""Local ordinary two-source IBD. Clones the matched offline Devnet pair only. No credentials, whitelist or external peers."""
from pathlib import Path
import sys,os,re,shutil,subprocess,signal,http.client,tomllib,hashlib,time,json,datetime,socket,traceback,collections
import concurrent.futures as cf
os.umask(0o077)
os.environ.update(RAYON_NUM_THREADS='2',TOKIO_WORKER_THREADS='2')
root=Path(__file__).resolve().parent
base=root.parent.parent/'devnet'
earlier=sys.argv[-1]=='--early'
if earlier:sys.argv.pop()
observe_mode=(sys.argv[-1] if __name__=='__main__' and sys.argv[-1] in ['--idle-long','--idle-short','--live-long','--live-short'] else '')
prefer_drop=(__name__=='__main__' and sys.argv[-1]=='--split-header-crash') or bool(observe_mode)
split=(__name__=='__main__' and sys.argv[-1]=='--split-crash') or prefer_drop
abrupt=(__name__=='__main__' and sys.argv[-1]=='--crash') or split
if abrupt:sys.argv.pop()
def snapshot():
    """Choose a completed, stopped pair from this checkout, never live mainnet data."""
    where=base.parent/'suites/restart'
    action='clean' if abrupt else 'normal'
    height=12080 if abrupt else 60080
    for pair in sorted(where.glob(f'A-B-{action}-*'), reverse=True):
        if pair.is_symlink() or not (pair/'results.jsonl').is_file():
            continue
        if not (pair/'blocks.jsonl').is_file():
            continue
        if not all((pair/role/'data/db/CURRENT').is_file() for role in ['source','receiver']):
            continue
        rows=(pair/'results.jsonl').read_text().splitlines()[-3:]
        if len(rows)!=3:
            continue
        try:
            end,one,two=map(json.loads, rows)
        except json.JSONDecodeError:
            continue
        if (end.get('step')=='passed' and end.get('same_blocks')==height
                and all(x.get('step')=='stop' and x.get('returncode')==0 for x in [one,two])):
            return pair
    raise SystemExit(f"No stopped {action} snapshot at {height}. Run suites/restart/launch.py as described in suites/multi/README.md.")

seed=snapshot()
assert root.name=='multi' and root.parent.name=='suites'
versions=('A','B')
fixtures={'A':seed/'source','B':seed/'receiver'}
stops=[json.loads(row) for row in (seed/'results.jsonl').read_text().splitlines()[-3:]]
assert stops[0]['step']=='passed' and stops[0]['same_blocks']==(12080 if abrupt else 60080) and all(x['step']=='stop' and x['returncode']==0 for x in stops[1:])
target,hash0=stops[0]['tip']
if not __debug__:
    raise SystemExit('Run with Python assertions enabled')
for name in ['ckbA','ckbB','always_success']:
    assert hashlib.sha256((base/name).read_bytes()).hexdigest()+'  '+name in (base/'SHA256SUMS').read_text().splitlines()
def build_name(slot):
    text=subprocess.check_output([str(base/('ckb'+slot)), '--version'],text=True).strip()
    return text.removeprefix('ckb ').split()[0]
spec=(seed/'source/specs/dev.toml').read_text()
assert spec==(seed/'receiver/specs/dev.toml').read_text() and tomllib.loads(spec)['name']=='ckb_dev'
def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='milliseconds')
def emit(step,**kw):
    row=dict(time=timestamp(),step=step,**kw)
    with (run/'log.jsonl').open('a') as f: print(json.dumps(row),file=f)
    print(run.name,step,str(kw)[:275],flush=True)
def wait(name,f,timeout=40):
    cutoff=time.monotonic()+timeout
    while time.monotonic()<cutoff:
        result=f()
        if result:return result
        time.sleep(.035)
    raise TimeoutError(name)
class Node:
    def __init__(self,name,ver,port,seeded=None):
        self.seeded=(name!="D") if seeded is None else seeded
        self.name=name;self.ver=ver;self.port=port
        self.path=run/name;self.log=run/(name+'.log');self.conn=None;self.proc=None
        (self.path/'specs').mkdir(parents=True)
        (self.path/'specs/dev.toml').write_text(spec)
        src=fixtures[ver]
        cfg=(src/'ckb.toml').read_text()
        cfg=re.sub(r"^whitelist_.*\n","",cfg,flags=re.M)
        cfg=re.sub(r"^listen_addresses = .*$",f'listen_addresses = ["/ip4/127.0.0.1/tcp/{port+1}"]',cfg,flags=re.M)
        cfg=re.sub(r"^listen_address = .*$",f'listen_address = "127.0.0.1:{port}"',cfg,flags=re.M)
        cfg=cfg.replace('connect_outbound_interval_secs = 3','connect_outbound_interval_secs = 3600')
        cfg=cfg.replace('"Discovery", ','').replace(', "HolePunching"','')
        cfg=cfg.replace('ckb_sync=debug','ckb_sync=debug,ckb_network=debug')
        if name=='D': cfg=cfg.replace('max_outbound_peers = 0','max_outbound_peers = 2')
        parsed=tomllib.loads(cfg); n=parsed['network']
        assert n['listen_addresses']==[f'/ip4/127.0.0.1/tcp/{port+1}'] and parsed['rpc']['listen_address']==f'127.0.0.1:{port}'
        assert not n['bootnodes'] and not n['dns_seeds'] and not n.get('whitelist_only') and not n['upnp']
        assert 'Discovery' not in n['support_protocols'] and not parsed['sentry']['dsn']
        assert parsed['data_dir']=='data' and parsed['chain']['spec']==dict(file='specs/dev.toml') and not parsed['logger']['log_to_file']
        assert n['max_outbound_peers']==(2 if name=='D' else 0) and n['connect_outbound_interval_secs']==3600
        (self.path/'ckb.toml').write_text(cfg)
        shutil.copyfile(src/'default.db-options',self.path/'default.db-options')
        if self.seeded:
            (self.path/'data').mkdir()
            for key in ('db','indexer','ancient'):
                db=src/'data'/key
                assert not db.is_symlink() and not any(x.is_symlink() for x in db.rglob('*'))
                shutil.copytree(db, self.path/'data'/key)
        assert not (self.path/'data/network').exists()
    def post(self,data):
        assert self.proc and self.proc.poll() is None,(self.name,'dead')
        if self.conn is None:self.conn=http.client.HTTPConnection('127.0.0.1',self.port,timeout=15)
        self.conn.request('POST','/',json.dumps(data),{'Content-Type':'application/json'})
        with self.conn.getresponse() as f:
            assert f.status==200,f.status
            return json.load(f)
    def ask(self,method,*args):
        data=self.post(dict(jsonrpc='2.0',id=1,method=method,params=args))
        assert 'result' in data,(self.name,method,data)
        return data['result']
    def blocks(self,heights):
        data=self.post([dict(jsonrpc='2.0',id=h,method='get_block_by_number',params=[hex(h),'0x0']) for h in heights])
        assert isinstance(data,list),str(data)[:200]
        d={x['id']:x['result'] for x in data}
        assert len(d)==len(heights) and all(d[h] and d[h].startswith('0x') for h in heights)
        return d
    def tip(self):
        h=self.ask('get_tip_header')
        return [int(h['number'],16),h['hash']]
    def start(self):
        for p in [self.port,self.port+1]:
            assert 40100<=p<=41199
            with socket.socket() as s:s.bind(('127.0.0.1',p))
        with self.log.open('ab') as f:
            self.proc=subprocess.Popen([str(base/('ckb'+self.ver)),'run','--ba-advanced'],cwd=self.path,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
        def ready():
            try:return self.ask('local_node_info')
            except (OSError,http.client.HTTPException):
                if self.conn:self.conn.close()
                self.conn=None
                return None
        info=wait('startup '+self.name,ready,60)
        self.id=info['node_id']
        assert info['version'].removeprefix('ckb ').split()[0] == build_name(self.ver)
        assert self.ask('get_blockchain_info')['chain']=='ckb_dev'
        assert not self.ask('get_peers') and not self.ask('get_banned_addresses')
        st=self.ask('sync_state')
        assert st['ibd']==(not self.seeded),st
        if not self.seeded:assert self.tip()[0]==0
        else:assert self.tip()==getattr(self,'reboot_tip',[target,hash0])
        emit('start',node=self.name,id=self.id,pid=self.proc.pid,ver=info['version'],tip=self.tip(),ibd=st['ibd'],genesis=self.ask('get_block_hash','0x0'))
    def stop(self):
        if self.proc is None or self.proc.poll() is not None:return
        self.proc.send_signal(signal.SIGINT)
        if self.conn:self.conn.close()
        try:code=self.proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.proc.terminate();code=self.proc.wait(timeout=25)
        emit('stop',node=self.name,pid=self.proc.pid,code=code)
        assert code==0
    def peercheck(self,*peers):
        found=self.ask('get_peers')
        for x in found:
            assert x['node_id'] in ids.values() and x['is_outbound']==(self.name=='D'),x
            if not {'0x64','0x65'}<={a['id'] for a in x['protocols'] if a.get('version')}:return False
        return {x['node_id'] for x in found}=={x.id for x in peers} and len(found)==len(peers)
    def mine(self):
        h,b=self.tip()
        wait('tx pool',lambda:self.ask('tx_pool_info')['tip_hash']==b)
        new=self.ask('generate_block')
        assert self.tip()==[h+1,new]
        return new
class Track:
    def __init__(self,node):
        self.reader=node.log.open('rb');self.node=node;self.records={}
        self.rex=re.compile(rb'(?:BlockProcess received block|respond_block) (\d+) Byte32\((0x[0-9a-f]{64})\)')
    def read(self):
        data=self.reader.read()
        if not data.endswith(b'\n'):
            i=data.rfind(b'\n')+1; self.reader.seek(i-len(data),1);data=data[:i]
        for m in self.rex.finditer(data): self.records[m[2]]=int(m[1])
    def offset(self):return self.reader.tell()
def snap(nodes):
    return {s.name:dict(tip=s.tip(),sync=s.ask('sync_state'),peers=s.ask('get_peers'),bans=s.ask('get_banned_addresses'),index=s.ask('get_indexer_tip')) for s in nodes}
def until_cut():
    tracks=[Track(n) for n in [a,b,d]];start=time.monotonic()
    last=[0,0];ts=[0,0];tick=0
    with (run/'states.jsonl').open('a') as f:
        while True:
            for x in tracks:x.read()
            c,l,r=[x.records for x in tracks]
            got=[(e.keys()-o.keys()) & r.keys() for e,o in ((c,l),(l,c))]
            counts=[len(x) for x in got]
            t=time.monotonic()
            for i in range(2):
                if counts[i]>last[i]:ts[i]=t
            last=counts
            state=d.ask('sync_state')
            h=int(state['tip_number'],16);u=int(state['unverified_tip_number'],16)
            row=dict(time=timestamp(),h=h,u=u,ibd=state['ibd'],counts=counts,flight=int(state['inflight_blocks_count'],16),ages=[round(t-x,4) for x in ts])
            if t>tick:print(json.dumps(row),file=f,flush=True);tick=t+.07
            if h>=(180 if abrupt else 2500) and min(counts)>=(256 if abrupt and not earlier else 128) and max(row['ages'])<.19 and row['flight'] and counts[cut_index]>=max(counts)*(.02 if earlier else .25):
                before=snap([a,b,d])
                assert all(not v['bans'] for v in before.values())
                assert d.peercheck(a,b) and a.peercheck(d) and b.peercheck(d)
                assert state['ibd'] and u<target-(1000 if abrupt else 5000)
                if abrupt:
                    active=next(x for x in before['D']['peers'] if x['node_id']==[a,b][cut_index].id)
                    if int(active['sync_state']['inflight_count'],16)<1: continue
                emit('pre_cut',point=row,offsets={x.node.name:x.offset() for x in tracks},snapshot=before)
                for x in tracks:x.reader.close()
                return row
            if not state['ibd'] or u>=target-1000 or time.monotonic()-start>90:raise RuntimeError(('no suitable overlap',row))
            time.sleep(.004 if earlier else .018)
def fullcheck(x,y):
    seed_rows={i:sha for i,blockhash,sha in map(json.loads,(seed/'blocks.jsonl').read_text().splitlines())}
    end=y.tip()[0]
    assert x.tip()==y.tip()
    with (run/'block-sha256.tsv').open('w') as f,cf.ThreadPoolExecutor(max_workers=2) as pool:
        print('height\t'+x.name+'\t'+y.name,file=f)
        for i in range(0,end+1,96):
            hs=range(i,min(end+1,i+96))
            xs,ys=pool.map(lambda n:n.blocks(hs),[x,y])
            for h in hs:
                assert xs[h]==ys[h],h
                sha=hashlib.sha256(bytes.fromhex(xs[h][2:])).hexdigest()
                assert not 1<=h<=target or sha==seed_rows[h],h
                print(h,sha,sha,sep='\t',file=f)
    emit('blocks_equal',through=end,including_genesis=end+1,seed_equal=len(seed_rows))
def paired():
    return d.peercheck(stay) and stay.peercheck(d)
def indexed():
    return all((x.ask('get_indexer_tip') or {}).get('block_hash')==stay.tip()[1] for x in (d,stay))
def follow():
    wait('pair',paired)
    expected=stay.tip() if split else [target,hash0]
    with (run/'states.jsonl').open('a') as f:
        while True:
            s=d.ask('sync_state');h=int(s['tip_number'],16)
            ps=d.ask('get_peers')
            assert [x['node_id'] for x in ps]==[stay.id],ps
            row=dict(time=timestamp(),h=h,u=int(s['unverified_tip_number'],16),ibd=s['ibd'],peer=ps[0]['node_id'],flight=int(s['inflight_blocks_count'],16))
            print(json.dumps(row),file=f,flush=True)
            if not s['ibd'] and h==expected[0]:break
            if time.monotonic()-cut_time>(95 if split else 240):raise TimeoutError(row)
            time.sleep(.075)
    dt=round(time.monotonic()-cut_time,3)
    assert stay.tip()==d.tip()==expected
    wait('indexers',indexed,60)
    emit('caught_up',seconds=dt,snapshot=snap([d,stay]))
    for x,y in ([] if split else [(stay,d),(d,stay)]):
        hs=[]
        for _ in range(4):
            h=x.mine()
            wait('follow',lambda:y.tip()==x.tip(),50)
            hs.append(h)
        assert paired()
        emit('follow',from_node=x.name,to=y.name,hashes=hs,tip=x.tip())
    wait('live indexes',indexed,60)
    fullcheck(stay,d)
    end=snap([stay,d])
    assert all(not v['bans'] for v in end.values()) and indexed() and paired()
    emit('pair_pass' if abrupt else 'pass',snapshot=end)
def go():
    global a,b,d,ids,cut_time,stay,cut_index,run
    rx,va,vb,drop,port=sys.argv[1:];port=int(port)
    assert all(v in versions for v in [rx,va,vb]) and drop in ('A','B')
    run=root/((observe_mode[2:]+'-' if observe_mode else 'header-crash-' if prefer_drop else 'split-crash-' if split else 'crash-' if abrupt else '')+f'{rx}-{va}-{vb}-{drop}-{port}')
    run.mkdir()
    shutil.copyfile(__file__,run/'runner.py')
    shutil.copyfile(seed/'blocks.jsonl',run/'reference.jsonl')
    emit('case',receiver=rx,A=va,B=vb,cut=drop,ports=port,seed=seed.name,target=target,signal='SIGKILL' if abrupt else 'SIGINT')
    a,b,d=[Node(name,ver,port+i*2) for i,(name,ver) in enumerate([('A',va),('B',vb),('D',rx)])]
    gone,stay=(a,b) if drop=='A' else (b,a);cut_index=0 if drop=='A' else 1
    try:
        for n in [a,b]:n.start()
        if split:
            short=[a.mine() for _ in range(2)]
            long=[b.mine() for _ in range(4)]
            assert a.ask('get_header',short[0])['parent_hash']==b.ask('get_header',long[0])['parent_hash']==hash0
            assert short[0]!=long[0] and not a.ask('get_peers') and not b.ask('get_peers')
            gone.reboot_tip=gone.tip()
            emit('split',short=short,strong=long,snapshot=snap([a,b]))
        d.start()
        ids={n.name:n.id for n in (a,b,d)}
        assert len(set(ids.values()))==3
        lead=(stay if observe_mode.endswith('-short') else gone)
        if observe_mode:assert drop=='B'
        for n in ((lead,stay if lead is gone else gone) if prefer_drop else (a,b)):
            d.ask('add_node',n.id,f'/ip4/127.0.0.1/tcp/{n.port+1}')
            wait('peer '+n.name,lambda:n.peercheck(d),10)
            if prefer_drop and n is lead:
                wait('selected header source',lambda:int(d.ask('sync_state')['best_known_block_number'],16)>0,15)
                emit('first_headers',source=n.name,snapshot=snap([d,n]))
        wait('peers',lambda:d.peercheck(a,b),10)
        emit('linked',snapshot=snap([a,b,d]))
        point=until_cut()
        cut_time=time.monotonic()
        if abrupt:
            assert gone.path in (run/'A',run/'B') and gone.proc.poll() is None and gone.proc.args[0]==str(base/('ckb'+gone.ver))
            gone.proc.kill()
            rc=gone.proc.wait(timeout=20)
            assert rc==-signal.SIGKILL
            gone.conn.close();gone.conn=None
            emit('crash',node=gone.name,pid=gone.proc.pid,code=rc)
        else:gone.stop()
        wait('lost one',paired,30)
        emit('isolated',snapshot=snap([stay,d]),offsets={x.name:x.log.stat().st_size for x in (stay,d)})
        follow()
        if abrupt:
            assert paired() and d.tip()[0]==(stay.tip()[0] if split else target+8) and gone.proc.poll()==-signal.SIGKILL
            assert (gone.path/'data/db/CURRENT').exists()
            saved=gone.id
            def free():
                try:
                    for p in (gone.port,gone.port+1):
                        with socket.socket() as s:s.bind(('127.0.0.1',p))
                    return True
                except OSError:return False
            wait('local listener released',free,105)
            gone.start()
            assert gone.id==saved and gone.tip()==getattr(gone,'reboot_tip',[target,hash0]) and not gone.ask('get_peers')
            assert paired()
            emit('stale_return',snapshot=snap([a,b,d]))
            d.ask('add_node',gone.id,f'/ip4/127.0.0.1/tcp/{gone.port+1}')
            def three():
                return d.peercheck(a,b) and a.peercheck(d) and b.peercheck(d)
            def all_equal():
                tip=d.tip()
                return all(x.tip()==tip and (x.ask('get_indexer_tip') or {}).get('block_hash')==tip[1] for x in [a,b,d])
            wait('three links',three,50)
            if observe_mode:
                obs_start=time.monotonic();extra=[];last=-5
                while True:
                    now=time.monotonic()-obs_start
                    if now-last>=2:
                        assert three()
                        emit('idle' if not extra else 'activity',elapsed=round(now,3),extra=extra,snapshot=snap([a,b,d]))
                        last=now
                    if observe_mode.startswith('--live') and now>8+len(extra)*3 and len(extra)<6:
                        extra.append(b.mine())
                        emit('new_block',elapsed=round(now,3),block=extra[-1],tip=b.tip())
                    if all_equal() and (not observe_mode.startswith('--live') or len(extra)==6):break
                    if now>=(345 if observe_mode.startswith('--idle') else 110):
                        assert three() and all(not x.ask('get_banned_addresses') for x in [a,b,d])
                        emit('no_convergence',elapsed=round(now,3),snapshot=snap([a,b,d]))
                        return
                    time.sleep(.12)
                emit('converged',elapsed=round(time.monotonic()-obs_start,3),extra=extra)
            else:
                extra=[]
                try:
                    wait('returnee resync',all_equal,90)
                except TimeoutError:
                    emit('pilot_timeout',snapshot=snap([a,b,d]))
                    raise
            if split:
                assert d.tip()==[target+4+len(extra),(long+extra)[-1]]
                assert all(n.ask('get_block_hash',hex(target+1))==long[0] for n in (a,b,d))
            emit('rejoined',snapshot=snap([a,b,d]))
            for miner in [gone,stay,d]:
                bh=miner.mine()
                wait('both peers follow',lambda:all(n.tip()[1]==bh for n in [a,b,d]),65)
                assert three()
                emit('follow_all',miner=miner.name,tip=miner.tip())
            wait('three indexes',all_equal,60)
            assert three() and all(not n.ask('get_banned_addresses') for n in [a,b,d])
            final_height=target+(7 if split else 11)+len(extra)
            assert d.tip()[0]==final_height
            with (run/'rejoined-sha256.tsv').open('w') as f,cf.ThreadPoolExecutor(max_workers=3) as pool:
                print('height\tA\tB\tD',file=f)
                for i in range(0,final_height+1,96):
                    hs=range(i,min(final_height+1,i+96))
                    xs,ys,zs=pool.map(lambda n:n.blocks(hs),[a,b,d])
                    for h in hs:
                        assert xs[h]==ys[h]==zs[h]
                        sha=hashlib.sha256(bytes.fromhex(xs[h][2:])).hexdigest()
                        print(h,sha,sha,sha,sep='\t',file=f)
            assert three() and all_equal() and all(not n.ask('get_banned_addresses') for n in [a,b,d])
            emit('pass',snapshot=snap([a,b,d]),through=final_height)
    except BaseException:
        emit('error',trace=traceback.format_exc())
        raise
    finally:
        for n in (d,stay,gone):
            try:n.stop()
            except Exception:emit('cleanup_error',node=n.name,trace=traceback.format_exc())
if __name__=='__main__':go()
