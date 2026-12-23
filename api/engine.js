import { randomUUID } from 'node:crypto'
export const instruments = [
  ['AAPL','Apple',190],['NVDA','NVIDIA',138],['MSFT','Microsoft',421],['TSLA','Tesla',248],['AMZN','Amazon',211],['GOOGL','Alphabet',176]
].map(([symbol,name,reference])=>({symbol,name,reference,tickSize:.01}))
export const open = o => ['NEW','PARTIAL'].includes(o.status)
const round = (n,d=6)=>Number(n.toFixed(d))
export function quote(symbol,mid) {
  const last=round(mid,2)
  const levels=sign=>Array.from({length:5},(_,i)=>({price:round(last+sign*(i+1)*.01,2),qty:(i+1)*4}))
  return {symbol,last,bid:round(last-.01,2),ask:round(last+.01,2),bids:levels(-1),asks:levels(1),time:new Date().toISOString()}
}
export function fresh(){
  return {cash:100000,margin:false,positions:{},orders:[],fills:[],alerts:[],notifications:[],watchlist:['AAPL','NVDA','MSFT'],quotes:Object.fromEntries(instruments.map(i=>[i.symbol,quote(i.symbol,i.reference)]))}
}
export function portfolio(s){
  const positions=Object.entries(s.positions).filter(([,p])=>p.qty>0).map(([symbol,p])=>({...p,symbol,value:round(p.qty*s.quotes[symbol].last,4),pnl:round((s.quotes[symbol].last-p.avgPrice)*p.qty,4)}))
  const equity=round(s.cash+positions.reduce((sum,p)=>sum+p.value,0),4)
  const reserved=s.orders.filter(o=>open(o)&&o.side==='BUY').reduce((sum,o)=>sum+(o.qty-o.filledQty)*o.reservePrice,0)
  return {cash:s.cash,equity,pnl:round(equity-100000,4),positions,margin:s.margin,buyingPower:round(Math.max(0,s.cash+(s.margin?equity:0)-reserved),4)}
}
function demand(ok,message){if(!ok) throw Error(message)}
export function place(s,b){
  const {symbol,side,type,qty,limitPrice,stopPrice,idempotencyKey}=b
  demand(typeof idempotencyKey==='string'&&idempotencyKey.length>0&&idempotencyKey.length<=128,'Supply an idempotency key')
  const signature=JSON.stringify([symbol,side,type,qty,limitPrice,stopPrice])
  const prior=s.orders.find(o=>o.idempotencyKey===idempotencyKey)
  if(prior){demand(prior.signature===signature,'Key already used for another order');return prior}
  demand(instruments.some(i=>i.symbol===symbol)&&['BUY','SELL'].includes(side)&&['LIMIT','STOP','MARKET'].includes(type),'Invalid order')
  demand(Number.isFinite(qty)&&qty>0&&qty<=1000&&qty===round(qty),'Use up to 1,000 shares and six decimals')
  const price=type==='LIMIT'?limitPrice:stopPrice
  if(type!=='MARKET') demand(Number.isFinite(price)&&price>0&&price<=1000000&&price===round(price,2),'Price must be positive in whole cents')
  const reservePrice=type==='LIMIT'?price:Math.max(s.quotes[symbol].last+.05,stopPrice||0)
  const held=s.positions[symbol]?.qty||0
  const pending=s.orders.filter(o=>open(o)&&o.symbol===symbol&&o.side===side).reduce((a,o)=>a+o.qty-o.filledQty,0)
  if(side==='BUY'){
    demand(qty*reservePrice<=portfolio(s).buyingPower,'Insufficient buying power')
    demand(round(held+pending+qty)<=1000,'Position limit is 1,000 shares')
  } else demand(round(qty+pending)<=held,'Insufficient available shares')
  const o={id:randomUUID(),symbol,side,type,qty,limitPrice,stopPrice,idempotencyKey,signature,reservePrice,filledQty:0,status:'NEW',createdAt:new Date().toISOString()}
  s.orders.push(o); match(s,symbol); return o
}
export function match(s,symbol){
  const q=s.quotes[symbol]
  for(const side of ['BUY','SELL']){
    const buy=side==='BUY'
    const price=o=>o.type==='LIMIT'?o.limitPrice:(buy?Infinity:-Infinity)
    const queue=s.orders.filter(o=>open(o)&&o.side===side&&o.symbol===symbol).filter(o=>{
      if(o.type!=='STOP')return true
      if(buy?q.last>=o.stopPrice:q.last<=o.stopPrice)o.triggered=true
      return o.triggered
    }).sort((a,b)=>buy?price(b)-price(a):price(a)-price(b))
    for(const o of queue){
      for(const level of buy?q.asks:q.bids){
        if(!level.qty||(buy?level.price>price(o):level.price<price(o)))continue
        const qty=Math.min(round(o.qty-o.filledQty),level.qty)
        if(buy && round(qty*level.price,4)>round(portfolio(s).buyingPower+(o.qty-o.filledQty)*o.reservePrice,4)){o.status='CANCELLED';break}
        const p=s.positions[symbol]||={qty:0,avgPrice:0}
        if(buy)p.avgPrice=round((p.qty*p.avgPrice+qty*level.price)/(p.qty+qty),4)
        p.qty=round(p.qty+(buy?qty:-qty))
        s.cash=round(s.cash+(buy?-1:1)*qty*level.price,4)
        level.qty=round(level.qty-qty); o.filledQty=round(o.filledQty+qty)
        s.fills.push({id:randomUUID(),orderId:o.id,symbol,side,price:level.price,qty,executedAt:new Date().toISOString()})
        o.status=o.filledQty===o.qty?'FILLED':'PARTIAL'
        if(o.status==='FILLED')break
      }
      if(o.status==='FILLED'&&!s.notifications.some(n=>n.id===o.id))s.notifications.unshift({id:o.id,message:side+' '+o.qty+' '+symbol+' filled'})
    }
  }
}
