// Exercises a running local stack using a small round trip in the paper account.
import assert from 'node:assert/strict'
import WebSocket from 'ws'
import {randomUUID} from 'node:crypto'
const url=process.env.TEST_URL||'http://localhost:3100'
async function call(path,body,method){
 const res=await fetch(url+'/api/'+path,{method:method||(body?'POST':'GET'),headers:{'Content-Type':'application/json'},body:body&&JSON.stringify(body)})
 assert.ok(res.ok,path+' '+res.status);return res.json()
}
assert.ok((await (await fetch(url)).text()).includes('Trading desk'))
assert.equal((await call('health')).status,'ok')
assert.ok((await call('instruments/AAPL/candles')).length)
const socket=new WebSocket(process.env.TEST_WS||'ws://localhost:4100/ws')
try{
 await new Promise((resolve,reject)=>{
   const timer=setTimeout(()=>reject(Error('Quote stream timed out')),10000)
   socket.once('error',reject)
   socket.once('open',()=>socket.send(JSON.stringify({type:'subscribe',channels:['quotes:AAPL']})))
   socket.on('message',data=>{const e=JSON.parse(data);if(e.type==='quote'&&e.symbol==='AAPL'){clearTimeout(timer);resolve()}})
 })
 const base={symbol:'AAPL',type:'MARKET',side:'BUY',qty:.125,idempotencyKey:randomUUID()}
 const buy=await call('orders',base)
 assert.equal(buy.status,'FILLED');assert.equal((await call('orders',base)).id,buy.id)
 assert.equal((await call('orders',{...base,side:'SELL',idempotencyKey:randomUUID()})).status,'FILLED')
 const limit=await call('orders',{...base,type:'LIMIT',limitPrice:.01,idempotencyKey:randomUUID()})
 assert.equal((await call('orders/'+limit.id,undefined,'DELETE')).status,'CANCELLED')
 assert.ok((await call('fills')).some(f=>f.orderId===buy.id))
 console.log('Passed web, REST, candles, quote stream, fractional round trip, retry, cancellation and fill history.')
}finally{socket.close()}
