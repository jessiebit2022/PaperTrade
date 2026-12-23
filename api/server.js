import 'reflect-metadata'
import {Module} from '@nestjs/common'
import {NestFactory} from '@nestjs/core'
import {json} from 'express'
import {WebSocketServer} from 'ws'
import pg from 'pg'
import {createClient} from 'redis'
import {Kafka} from 'kafkajs'
import {randomUUID} from 'node:crypto'
import {fresh,quote,place,match,portfolio,open,instruments} from './engine.js'

const db=new pg.Pool({connectionString:process.env.DATABASE_URL})
const uid='00000000-0000-4000-8000-000000000001'
let state=fresh()
for(const i of instruments)await db.query('INSERT INTO instruments VALUES($1,$2,$3) ON CONFLICT DO NOTHING',[i.symbol,i.name,i.tickSize])
const saved=(await db.query('SELECT * FROM users WHERE id=$1',[uid])).rows[0]
Object.assign(state,saved.settings,{cash:+saved.cash_balance})
state.orders=(await db.query('SELECT details FROM orders ORDER BY created_at,ctid')).rows.map(r=>r.details)
state.fills=(await db.query('SELECT f.id,order_id AS "orderId",symbol,side,price::float8, f.qty::float8,executed_at AS "executedAt" FROM fills f JOIN orders o ON o.id=f.order_id ORDER BY executed_at')).rows
for(const p of (await db.query('SELECT * FROM positions')).rows)state.positions[p.symbol]={qty:+p.qty,avgPrice:+p.avg_price}
for(const i of instruments){
  await db.query(`INSERT INTO quotes SELECT t,$1,v-.01,v+.01,v FROM (SELECT t,round(($2::numeric*(1+.003*sin(extract(epoch from t)/570)+.0015*cos(extract(epoch from t)/93)))::numeric,2) v FROM generate_series(date_trunc('minute',now())-interval '2 hours',date_trunc('minute',now())-interval '1 minute',interval '1 minute') t) seed WHERE NOT EXISTS(SELECT FROM quotes WHERE symbol=$1)`,[i.symbol,i.reference])
  const latest=await db.query('SELECT last FROM quotes WHERE symbol=$1 ORDER BY time DESC LIMIT 1',[i.symbol])
  state.quotes[i.symbol]=quote(i.symbol,+latest.rows[0].last)
}
const redis=createClient({url:process.env.REDIS_URL})
redis.on('error',e=>console.error('Redis',e.message))
redis.connect().catch(console.error)
const producer=new Kafka({clientId:'papertrade',brokers:[process.env.KAFKA_BROKER||'localhost:9092'],retry:{retries:2}}).producer()
let publishing=false
setInterval(async()=>{
  if(publishing)return
  publishing=true
  try{
    const {rows}=await db.query('SELECT * FROM outbox ORDER BY id LIMIT 100')
    if(rows.length){
      await producer.connect()
      await producer.send({topic:'papertrade.events',messages:rows.map(r=>({key:String(r.id),value:JSON.stringify(r.event)}))})
      await db.query('DELETE FROM outbox WHERE id<= $1',[rows.at(-1).id])
    }
  }catch(e){console.error('Kafka',e.message)}finally{publishing=false}
},2500)
const ws=new WebSocketServer({noServer:true,maxPayload:8192})
const channel=e=>e.type==='quote'?'quotes:'+e.symbol:e.type==='notification'?'notifications':'orders'
ws.on('connection',socket=>{
  socket.channels=new Set()
  socket.on('error',()=>{})
  socket.on('message',data=>{try{
    const m=JSON.parse(data)
    if(m.type==='subscribe'&&Array.isArray(m.channels))socket.channels=new Set(m.channels)
  }catch{socket.close(1007)}})
})
let tail=Promise.resolve()
function change(fn,tick=false){
  const work=tail.then(async()=>{
    const s=structuredClone(state), result=fn(s),events=[]
    const client=await db.connect()
    try{
      await client.query('BEGIN')
      const {margin,watchlist,alerts,notifications}=s
      await client.query('UPDATE users SET cash_balance=$1,settings=$2 WHERE id=$3',[s.cash,{margin,watchlist,alerts,notifications},uid])
      for(const [index,o] of s.orders.entries()){
        if(JSON.stringify(o)===JSON.stringify(state.orders[index]))continue
        await client.query('INSERT INTO orders VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(id) DO UPDATE SET status=excluded.status,filled_qty=excluded.filled_qty,details=excluded.details',[o.id,uid,o.symbol,o.side,o.type,o.qty,o.limitPrice,o.stopPrice,o.status,o.filledQty,o.createdAt,o.idempotencyKey,o])
        events.push({...o,orderType:o.type,type:'order'})
      }
      for(const f of s.fills.slice(state.fills.length)){
        await client.query('INSERT INTO fills VALUES($1,$2,$3,$4,$5)',[f.id,f.orderId,f.price,f.qty,f.executedAt])
        events.push({...f,type:'fill'})
      }
      for(const [symbol,p] of Object.entries(s.positions))if(JSON.stringify(p)!==JSON.stringify(state.positions[symbol]))
        await client.query('INSERT INTO positions VALUES($1,$2,$3,$4) ON CONFLICT(user_id,symbol) DO UPDATE SET qty=excluded.qty,avg_price=excluded.avg_price',[uid,symbol,p.qty,p.avgPrice])
      for(const n of s.notifications.slice(0,s.notifications.length-state.notifications.length))events.push({...n,type:'notification'})
      if(tick){
        for(const q of Object.values(s.quotes)){
          await client.query('INSERT INTO quotes VALUES($1,$2,$3,$4,$5)',[q.time,q.symbol,q.bid,q.ask,q.last])
          events.push({...q,type:'quote'})
        }
        await client.query('INSERT INTO equity_history VALUES(now(),$1,$2)',[uid,portfolio(s).equity])
      }
      for(const e of events)await client.query('INSERT INTO outbox(event) VALUES($1)',[e])
      await client.query('COMMIT')
    }catch(e){await client.query('ROLLBACK');throw e}finally{client.release()}
    state=s
    for(const e of events)for(const socket of ws.clients)if(socket.readyState===1&&socket.channels.has(channel(e)))socket.send(JSON.stringify(e))
    if(redis.isReady)redis.set('papertrade:quotes',JSON.stringify(s.quotes),{EX:10}).catch(console.error)
    return result
  })
  tail=work.catch(()=>{})
  return work
}
setInterval(()=>change(s=>{
  for(const i of instruments){
    const mid=Math.max(.1,s.quotes[i.symbol].last*(1+(Math.random()-.5)*.001))
    s.quotes[i.symbol]=quote(i.symbol,mid);match(s,i.symbol)
  }
  for(const a of s.alerts)if(!a.triggered&&(a.direction==='above'?s.quotes[a.symbol].last>=a.price:s.quotes[a.symbol].last<=a.price)){
    a.triggered=true;s.notifications.unshift({id:a.id,message:a.symbol+' crossed '+a.direction+' $'+a.price})
  }
},true).catch(console.error),2000)
class AppModule{}
Module({})(AppModule)
const app=await NestFactory.create(AppModule,{bodyParser:false})
const api=app.getHttpAdapter().getInstance()
api.use(json({limit:'16kb'}))
api.get('/health',(_,r)=>r.json({status:'ok'}))
api.get('/instruments',(_,r)=>r.json(instruments))
api.get('/quotes',async(_,r)=>r.json(redis.isReady?JSON.parse(await redis.get('papertrade:quotes')||'null')||state.quotes:state.quotes))
api.get('/instruments/:symbol/book',(q,r)=>state.quotes[q.params.symbol]?.asks?r.json(state.quotes[q.params.symbol]):r.sendStatus(404))
api.get('/instruments/:symbol/candles',async(q,r)=>{
  const {interval='1m',from=new Date(Date.now()-7200000),to=new Date()}=q.query
  const bucket={'1m':'1 minute','5m':'5 minutes','15m':'15 minutes','1h':'1 hour'}[interval]
  if(!bucket||!Number.isFinite(+new Date(from))||!Number.isFinite(+new Date(to))||new Date(from)>new Date(to))return r.status(400).json({error:'Invalid candle range'})
  r.json((await db.query('SELECT time_bucket($1::interval,time) AS time,first(last,time)::float8 AS open,max(last)::float8 AS high,min(last)::float8 AS low,last(last,time)::float8 AS close FROM quotes WHERE symbol=$2 AND time BETWEEN $3 AND $4 GROUP BY 1 ORDER BY 1 LIMIT 5000',[bucket,q.params.symbol,from,to])).rows)
})
api.get('/portfolio',(_,r)=>r.json(portfolio(state)))
api.get('/orders',(q,r)=>r.json(state.orders.filter(o=>!q.query.status||(q.query.status==='open'?open(o):o.status===q.query.status)).reverse()))
api.post('/orders',async(q,r)=>r.status(201).json(await change(s=>place(s,q.body))))
api.delete('/orders/:id',async(q,r)=>r.json(await change(s=>{
  const o=s.orders.find(o=>o.id===q.params.id);if(!o||!open(o))throw Error('Order is not open')
  o.status='CANCELLED';return o
})))
api.get('/fills',(q,r)=>r.json(state.fills.filter(f=>(!q.query.from||+new Date(f.executedAt)>=+new Date(q.query.from))&&(!q.query.to||+new Date(f.executedAt)<=+new Date(q.query.to))).reverse()))
api.get('/desk',(_,r)=>r.json({watchlist:state.watchlist,alerts:state.alerts,notifications:state.notifications.slice(0,30)}))
api.post('/watchlist',async(q,r)=>r.json(await change(s=>{
  const {symbol}=q.body;if(!instruments.some(i=>i.symbol===symbol))throw Error('Unknown symbol')
  s.watchlist=s.watchlist.includes(symbol)?s.watchlist.filter(v=>v!==symbol):[...s.watchlist,symbol];return s.watchlist
})))
api.post('/alerts',async(q,r)=>r.json(await change(s=>{
  const {symbol,price,direction}=q.body
  if(!instruments.some(i=>i.symbol===symbol)||!(Number.isFinite(price)&&price>0)||!['above','below'].includes(direction))throw Error('Invalid alert')
  const a={id:randomUUID(),symbol,price,direction,triggered:false};s.alerts.push(a);return a
})))
api.post('/margin',async(q,r)=>r.json(await change(s=>{
  if(typeof q.body.enabled!=='boolean')throw Error('Supply a boolean')
  s.margin=q.body.enabled
  if(!s.margin&&s.cash<s.orders.filter(o=>open(o)&&o.side==='BUY').reduce((a,o)=>a+(o.qty-o.filledQty)*o.reservePrice,0))throw Error('Margin is in use')
  return portfolio(s)
})))
api.get('/performance',async(_,r)=>r.json((await db.query('SELECT time,equity::float8 FROM (SELECT * FROM equity_history ORDER BY time DESC LIMIT 360) recent ORDER BY time')).rows))
api.get('/leaderboard',async(_,r)=>r.json((await db.query('SELECT email, (cash_balance+coalesce(sum(p.qty*q.last),0))::float8 AS equity FROM users u LEFT JOIN positions p ON p.user_id=u.id LEFT JOIN LATERAL (SELECT last FROM quotes WHERE symbol=p.symbol ORDER BY time DESC LIMIT 1) q ON true GROUP BY u.id ORDER BY equity DESC')).rows))
api.use((e,q,r,next)=>{console.error(e.message);r.status(400).json({error:e.message})})
await app.listen(4000,'0.0.0.0')
app.getHttpServer().on('upgrade',(req,socket,head)=>{
  if(req.url!=='/ws')return socket.destroy()
  ws.handleUpgrade(req,socket,head,client=>ws.emit('connection',client,req))
})
