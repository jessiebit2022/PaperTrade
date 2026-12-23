import test from 'node:test'
import assert from 'node:assert/strict'
import {fresh,place,portfolio,match,quote} from './engine.js'
const buy=(s,key,changes={})=>place(s,{symbol:'AAPL',side:'BUY',type:'MARKET',qty:.5,idempotencyKey:key,...changes})
test('fractional fills settle once and conflicting retries fail',()=>{
 const s=fresh(),o=buy(s,'a')
 assert.equal(o.status,'FILLED');assert.equal(s.cash,99904.995);assert.equal(buy(s,'a').id,o.id)
 assert.equal(s.fills.length,1);assert.throws(()=>buy(s,'a',{qty:1}),/Key/)
 buy(s,'b',{side:'SELL'});assert.equal(portfolio(s).positions.length,0)
})
test('limited depth awards better price then earliest arrival, with partial carryover',()=>{
 const s=fresh()
 const a=buy(s,'a',{type:'LIMIT',qty:40,limitPrice:185}),b=buy(s,'b',{type:'LIMIT',qty:40,limitPrice:185}),c=buy(s,'c',{type:'LIMIT',qty:12,limitPrice:186})
 s.quotes.AAPL=quote('AAPL',180);match(s,'AAPL')
 assert.deepEqual([c.filledQty,a.filledQty,b.filledQty],[12,40,8]);assert.equal(b.status,'PARTIAL')
})
test('stops activate on crossing, resting buys reserve cash and margin increases capacity',()=>{
 const s=fresh(),o=buy(s,'s',{type:'STOP',stopPrice:200})
 assert.equal(o.status,'NEW');s.quotes.AAPL=quote('AAPL',200);match(s,'AAPL');assert.equal(o.status,'FILLED')
 buy(s,'r',{qty:500,type:'LIMIT',limitPrice:180})
 assert.throws(()=>buy(s,'x',{qty:100}),/power/)
 s.margin=true;assert.equal(buy(s,'x',{qty:100}).status,'PARTIAL')
 assert.throws(()=>buy(s,'z',{qty:500,type:'LIMIT',limitPrice:1}),/Position limit/)
})
