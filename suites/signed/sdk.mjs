/** Isolated signed Devnet client.  Keys are ephemeral and never leave this process. */
import {createRequire} from 'node:module';
import {randomBytes} from 'node:crypto';
import {createInterface} from 'node:readline';
import assert from 'node:assert/strict';
import {ccc} from '@ckb-ccc/shell';
import {JsonRpcTransformers as rpc,TESTNET_SCRIPTS} from '@ckb-ccc/core/advanced';
const sdkVersion=createRequire(import.meta.url)('@ckb-ccc/core/package.json').version;
const port=Number(process.argv[2]);
assert(port>=41300 && port<=42299);
const url='http://127.0.0.1:'+port;
const sk=[randomBytes(32),randomBytes(32)];
const secp=ccc.KnownScript.Secp256k1Blake160,dao=ccc.KnownScript.NervosDao;
let scripts={...TESTNET_SCRIPTS};
function client(){return new ccc.ClientPublicTestnet({url,fallbacks:[],scripts,timeout:8000,maxConcurrent:1});}
function signer(c,i){return new ccc.SignerCkbPrivateKey(c,sk[i]);}
const locks=await Promise.all(sk.map(async (_,i)=>(await signer(client(),i).getAddressObjSecp256k1()).script));
const makeSearchKey=(n)=>({script:locks[n],scriptType:'lock',scriptSearchMode:'exact'});
const DAO={codeHash:scripts[dao].codeHash,hashType:'type',args:'0x'};
const received=new Map();
function tell(x){console.log(JSON.stringify(x,(_,v)=>typeof v==='bigint'?'0x'+v.toString(16):v));}
tell({sdkVersion,locks:locks.map(x=>rpc.scriptFrom(x)),dao:rpc.scriptFrom(DAO)});
let initialized=false;
async function run(m){
 const c=client();
 const queryPair=async call=>{
   const a=await call(),b=await call();assert.deepEqual(a,b);return a;
 };
 if(m.op==='init'){
   const g=m.genesis;
   const sHash=rpc.scriptTo(g.outputs[1].type).hash();
   const dHash=rpc.scriptTo(g.outputs[2].type).hash();
   assert.equal(sHash,scripts[secp].codeHash);assert.equal(dHash,scripts[dao].codeHash);
   scripts[secp]={codeHash:sHash,hashType:'type',cellDeps:[{cellDep:{outPoint:{txHash:m.depGroup,index:0},depType:'depGroup'}}]};
   scripts[dao]={codeHash:dHash,hashType:'type',cellDeps:[{cellDep:{outPoint:{txHash:g.hash,index:2},depType:'code'}}]};
   initialized=true;
   return {secp:scripts[secp],dao:scripts[dao]};
 }
 assert(initialized);
 if(m.op==='sign'){
   const from=m.from;
   const account=signer(c,from);
   const key=makeSearchKey(from);
   const {cells}=await queryPair(()=>c.findCellsPagedNoCache({...key,withData:true},'asc',100));
   const inputs=m.inputs.map(p=>{
     const r=cells.find(x=>x.outPoint.txHash===p.tx_hash&&x.outPoint.index===BigInt(p.index));
     assert(r,'Input not indexed');return r;
   });
   let fee=BigInt(m.fee??50000);
   let cap=inputs.reduce((a,b)=>a+b.cellOutput.capacity,0n);
   let since;
   if(m.claim){
     const {depositHeader,withdrawHeader}=await inputs[0].getNervosDaoInfo(c);
     assert.equal(m.headerDeps[0],depositHeader.hash); assert.equal(m.headerDeps[1],withdrawHeader.hash);
     cap+=await inputs[0].getDaoProfit(c);
     const unlock=ccc.calcDaoClaimEpoch(depositHeader,withdrawHeader);
     since=0x2000000000000000n|unlock.toNum();
   }
   const cash=m.amount?BigInt(m.amount):cap-fee;
   const outputs=[{capacity:cash,lock:locks[m.to],type:m.type?DAO:undefined}];
   if(cap>cash+fee)outputs.push({capacity:cap-cash-fee,lock:locks[from]});
   const tx=ccc.Transaction.from({inputs,outputs,outputsData:[m.data??'0x'],cellDeps:(m.type||m.claim)?scripts[dao].cellDeps.map(d=>d.cellDep):[],headerDeps:m.headerDeps??[]});
   if(since)tx.inputs[0].since=since;
   if(m.headerDeps)tx.setWitnessArgs(0,ccc.WitnessArgs.from({inputType:'0x0000000000000000'}));
   const signed=await account.signTransaction(tx);
   assert.equal(signed.getWitnessArgs(0)?.lock.length,132);
   assert.equal(await signed.getFee(c),fee);
   received.set(m.key,signed);
   return {hash:signed.hash(),fee,tx:rpc.transactionFrom(signed),sigBytes:65};
 }
 if(m.op==='send'){
   const tx=received.get(m.key);assert(tx);
   const hash=await c.sendTransactionNoCache(tx,'passthrough');
   assert.equal(tx.hash(),hash);return {hash};
 }
 if(m.op==='read'){
   const key=makeSearchKey(m.who);
   const pt=rpc.outPointTo(m.pt);
   const tip=await queryPair(()=>c.getTipHeader());
   const block=await queryPair(()=>c.getTip());
   assert.equal(tip.number,block);
   const cell=await queryPair(()=>c.getCellLiveNoCache(pt,true,true));
   const cellChain=await queryPair(()=>c.getCellLiveNoCache(pt,true,false));
   const tx=await queryPair(()=>c.getTransactionNoCache(pt.txHash));
   const {cells}=await queryPair(()=>c.findCellsPagedNoCache({...key,withData:true},'asc',100));
   const {transactions}=await queryPair(()=>c.findTransactionsPaged({...key,groupByTransaction:false},'desc',100));
   const grouped=await queryPair(()=>c.findTransactionsPaged({...key,groupByTransaction:true},'asc',100));
   const balance=await queryPair(()=>c.getCellsCapacity(key));
   assert.equal(balance,cells.reduce((s,v)=>s+v.cellOutput.capacity,0n));
   const fee=await queryPair(()=>c.getFeeRateStatistics(10));
   const feeRate=await queryPair(()=>c.getFeeRate(10));
   const indexed=cells.find(v=>v.outPoint.txHash===pt.txHash&&v.outPoint.index===pt.index);
   if(indexed)assert(indexed.cellOutput.eq(cellChain.cellOutput));
   if(tx)assert.equal(tx.transaction.hash(),pt.txHash);
   return {tip:tip.hash,block,live:!!cell,chainLive:!!cellChain,capacity:cell?.cellOutput.capacity,status:tx?.status??'unknown',
           created:tx?.blockHash,number:tx?.blockNumber,cycles:tx?.cycles,indexed:!!indexed,
           history:transactions.filter(v=>v.txHash===pt.txHash),grouped:grouped.transactions.filter(v=>v.txHash===pt.txHash),
           balance,fee,feeRate};
 }
 throw Error('unexpected action');
}
const rl=createInterface({input:process.stdin,crlfDelay:Infinity});
for await(const line of rl) {
 try{tell({result:await run(JSON.parse(line))});}
 catch(err){tell({error:err.message,stack:err.stack?.split('\n').slice(0,4)});}
}
