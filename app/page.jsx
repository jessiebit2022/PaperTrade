'use client'
import {useState,useEffect,useRef} from 'react'
const money=n=>n==null?'—':n.toLocaleString('en-US',{style:'currency',currency:'USD'})
const names={AAPL:'Apple',NVDA:'NVIDIA',MSFT:'Microsoft',TSLA:'Tesla',AMZN:'Amazon',GOOGL:'Alphabet'}
const tabs=['Overview','Portfolio','Activity','Alerts','Leaderboard']
async function api(path,body,method){
  const r=await fetch('/api/'+path,{method:method||(body?'POST':'GET'),headers:{'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined,cache:'no-store'})
  const data=await r.json();if(!r.ok)throw Error(data.error||'Request failed');return data
}
function Chart({data}){
  const [hover,setHover]=useState(null)
  if(!data.length)return <div className="empty">Waiting for observations…</div>
  const prices=data.map(d=>d.close??d.equity),max=Math.max(...prices),min=Math.min(...prices),span=max-min||1
  const x=i=>12+552*i/Math.max(1,prices.length-1),y=v=>18+135*(max-v)/span
  const path=prices.map((v,i)=>(i?'L':'M')+x(i)+' '+y(v)).join(' ')
  const h=hover==null?null:Math.min(prices.length-1,hover)
  return <div className="plot"><svg viewBox="0 0 644 185" role="img" aria-label="Price over time" onMouseLeave={()=>setHover(null)} onMouseMove={e=>{const b=e.currentTarget.getBoundingClientRect();setHover(Math.max(0,Math.round((((e.clientX-b.left)/b.width)*644-12)/552*(prices.length-1))))}}>
    <defs><linearGradient id="wash" x2="0" y2="1"><stop stopColor="#198f72" stopOpacity=".22"/><stop offset="1" stopColor="#198f72" stopOpacity=".01"/></linearGradient></defs>
    {[0,1,2,3].map(i=><g key={i}><line x1="10" x2="568" y1={18+i*45} y2={18+i*45} stroke="#dce3df" strokeDasharray="3 4"/><text x="580" y={22+i*45}>{(max-i*(max-min)/3).toFixed(2)}</text></g>)}
    <path d={path+' L'+x(prices.length-1)+' 158 L12 158Z'} fill="url(#wash)"/><path d={path} fill="none" stroke="#078268" strokeWidth="2.6"/>{h!==null&&<g><circle cx={x(h)} cy={y(prices[h])} r="4" fill="#123d34"/><text x={Math.min(500,x(h))} y={Math.max(14,y(prices[h])-8)}>{money(prices[h])}</text></g>}
    {[0,.33,.66,1].map(f=>{const i=Math.round(f*(prices.length-1));return <text key={f} x={x(i)} y="180" textAnchor={f===1?'end':'start'}>{new Date(data[i].time).toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})}</text>})}</svg></div>
}
function Grid({headers,rows,empty}){return rows.length?<div className="scroll"><table><thead><tr>{headers.map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>{rows.map((r,i)=><tr key={i}>{r.map((c,j)=><td key={j}>{c}</td>)}</tr>)}</tbody></table></div>:<p className="empty">{empty}</p>}
export default function Desk(){
 const [tab,T]=useState('Overview'),[symbol,S]=useState('AAPL'),[quotes,Q]=useState({}),[portfolio,P]=useState({}),[desk,D]=useState({}),[orders,O]=useState([]),[fills,F]=useState([]),[rank,R]=useState([]),[perf,H]=useState([]),[candles,C]=useState([]),[period,I]=useState('1m'),[side,B]=useState('BUY'),[type,Y]=useState('MARKET'),[qty,N]=useState('1'),[price,V]=useState(''),[target,A]=useState(''),[direction,G]=useState('above'),[message,M]=useState(''),[live,L]=useState(false),[pending,U]=useState(false)
 const busy=useRef(false),key=useRef(null)
 async function refresh(){
   const [q,p,d,o,f,r,h]=await Promise.all(['quotes','portfolio','desk','orders','fills','leaderboard','performance'].map(v=>api(v)))
   Q(q);P(p);D(d);O(o);F(f);R(r);H(h)
 }
 useEffect(()=>{let active=true,socket,retry
   const pull=()=>refresh().catch(()=>{if(active)L(false)})
   function connect(){socket=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.hostname+':4100/ws')
     socket.onopen=()=>{L(true);socket.send(JSON.stringify({type:'subscribe',channels:[...Object.keys(names).map(s=>'quotes:'+s),'orders','notifications']}))}
     socket.onmessage=e=>{const m=JSON.parse(e.data);if(m.type==='quote')Q(q=>({...q,[m.symbol]:m}));else pull()}
     socket.onclose=()=>{if(active){L(false);retry=setTimeout(connect,2000)}}}
   connect();pull();const timer=setInterval(pull,5000);return()=>{active=false;clearInterval(timer);clearTimeout(retry);socket.close()}
 },[])
 useEffect(()=>{let active=true;C([]);const load=()=>api('instruments/'+symbol+'/candles?interval='+period).then(v=>{if(active)C(v)}).catch(()=>{});load();const t=setInterval(load,5000);return()=>{active=false;clearInterval(t)}},[symbol,period])
 async function act(work){if(busy.current)return;busy.current=true;U(true);try{const msg=await work();M(msg);await refresh()}catch(e){M(e.message)}finally{busy.current=false;U(false)}}
 const q=quotes[symbol],delta=q&&candles.length?q.last-candles[0].open:null
 const orderRows=orders.map(o=>[o.symbol,o.side,o.type,o.qty,o.filledQty,o.status,['NEW','PARTIAL'].includes(o.status)?<button onClick={()=>act(async()=>{await api('orders/'+o.id,null,'DELETE');return 'Order cancelled'})}>Cancel</button>:null])
 function submit(e){e.preventDefault();act(async()=>{
   const body={symbol,side,type,qty:+qty,...(type==='LIMIT'?{limitPrice:+price}:type==='STOP'?{stopPrice:+price}:{})}
   const signature=JSON.stringify(body)
   if(key.current?.signature!==signature)key.current={signature,id:crypto.randomUUID()}
   const o=await api('orders',{...body,idempotencyKey:key.current.id});key.current=null;return o.symbol+' order · '+o.status
 })}
 return <><header><div className="brand"><span className="mark">▥</span> PaperTrade <em>Pro</em></div><div className="mode"><b/> Paper account</div></header>
 <main><div className="intro"><div><small>WORKSPACE / EQUITIES</small><h1>Trading desk<span>.</span></h1></div><div className="connection"><b className={live?'on':''}/>{live?'Feed connected':'Connecting'}<small>Simulated market</small></div></div>
 <nav>{tabs.map(t=><button key={t} className={t===tab?'active':''} onClick={()=>T(t)}>{t}</button>)}</nav>
 <section className="metrics">{[['Account equity',portfolio.equity],['Buying power',portfolio.buyingPower],['Cash balance',portfolio.cash],['Total P&L',portfolio.pnl]].map(([label,value],i)=><div key={label}><small>{label}</small><strong className={i===3?(value<0?'red':'green'):''}>{i===3&&value>0?'+':''}{money(value)}</strong></div>)}</section>
 {message&&<aside role="status">{message}<button onClick={()=>M('')} aria-label="Dismiss">×</button></aside>}
 {tab==='Overview'?<div className="columns"><div className="stack"><article><div className="heading"><h2>Market overview</h2><select aria-label="Chart interval" value={period} onChange={e=>I(e.target.value)}>{['1m','5m','15m','1h'].map(v=><option key={v}>{v}</option>)}</select></div><div className="instrument"><i>{symbol[0]}</i><div><select aria-label="Instrument" value={symbol} onChange={e=>S(e.target.value)}>{Object.keys(names).map(s=><option key={s}>{s}</option>)}</select><small>{names[symbol]} · Equity</small></div><button className="star" aria-label="Toggle watchlist" onClick={()=>act(async()=>{await api('watchlist',{symbol});return 'Watchlist updated'})}>{desk.watchlist?.includes(symbol)?'★':'☆'}</button></div><div className="last">{money(q?.last)} <label className={delta<0?'red':'green'}>{delta==null?'':(delta>=0?'+':'')+delta.toFixed(2)+' over chart'}</label></div><Chart data={candles}/></article>
 <article><div className="heading"><h2>Watchlist</h2><small>{desk.watchlist?.length||0} SYMBOLS</small></div><Grid headers={['Instrument','Last','Bid','Ask']} rows={(desk.watchlist||[]).map(s=>[<button className="ticker" onClick={()=>S(s)}>{s} <small>{names[s]}</small></button>,money(quotes[s]?.last),money(quotes[s]?.bid),money(quotes[s]?.ask)])} empty="Star an instrument to follow it."/></article></div>
 <div className="stack"><article><div className="heading"><h2>Order ticket</h2><strong className="chip">{symbol}</strong></div><form onSubmit={submit}><div className="switch">{['BUY','SELL'].map(s=><button type="button" key={s} className={side===s?'selected':''} onClick={()=>B(s)}>{s==='BUY'?'Buy':'Sell'}</button>)}</div><label>Order type<select value={type} onChange={e=>Y(e.target.value)}>{['MARKET','LIMIT','STOP'].map(t=><option key={t} value={t}>{t[0]+t.slice(1).toLowerCase()}</option>)}</select></label><label>Quantity in shares<input type="number" min=".000001" step=".000001" required value={qty} onChange={e=>N(e.target.value)}/></label>{type!=='MARKET'&&<label>{type==='LIMIT'?'Limit':'Stop'} price<input type="number" min=".01" step=".01" required value={price} onChange={e=>V(e.target.value)}/></label>}<div className="estimate"><small>Estimated value</small><strong>{money((type==='MARKET'?q?.last:+price)*(+qty)||0)}</strong></div><button className="primary" disabled={pending||!q}>{side==='BUY'?'Buy':'Sell'} {symbol} <span>→</span></button></form></article>
 <article><div className="heading"><h2>Order book</h2><small>{symbol}</small></div><Grid headers={['Bid size','Bid','Ask','Ask size']} rows={(q?.bids||[]).map((b,i)=>[b.qty,<b className="green">{money(b.price)}</b>,<b className="red">{money(q.asks[i].price)}</b>,q.asks[i].qty])} empty="Waiting for depth…"/></article></div></div>:
 <div className="stack">{tab==='Portfolio'?<><article><div className="heading"><h2>Equity history</h2><button onClick={()=>act(async()=>{await api('margin',{enabled:!portfolio.margin});return 'Margin setting updated'})}>2× margin {portfolio.margin?'on':'off'}</button></div><Chart data={perf}/></article><article><h2>Positions</h2><Grid headers={['Symbol','Shares','Average cost','Value','Unrealized P&L']} rows={(portfolio.positions||[]).map(p=>[p.symbol,p.qty,money(p.avgPrice),money(p.value),money(p.pnl)])} empty="Your first fill opens a position here."/></article></>:tab==='Activity'?<><article><h2>Orders</h2><Grid headers={['Symbol','Side','Type','Shares','Filled','Status','']} rows={orderRows} empty="Your submitted orders will appear here."/></article><article><h2>Trade history</h2><Grid headers={['Time','Symbol','Side','Quantity','Price']} rows={fills.map(f=>[new Date(f.executedAt).toLocaleTimeString(),f.symbol,f.side,f.qty,money(f.price)])} empty="No executions yet."/></article></>:tab==='Alerts'?<><article><h2>Price alerts</h2><form className="inline" onSubmit={e=>{e.preventDefault();act(async()=>{await api('alerts',{symbol,price:+target,direction});A('');return 'Alert created'})}}><label>Instrument<select value={symbol} onChange={e=>S(e.target.value)}>{Object.keys(names).map(s=><option key={s}>{s}</option>)}</select></label><label>Direction<select value={direction} onChange={e=>G(e.target.value)}><option>above</option><option>below</option></select></label><label>Target price<input required type="number" min=".01" step=".01" value={target} onChange={e=>A(e.target.value)}/></label><button className="primary">Create alert</button></form><Grid headers={['Symbol','Direction','Target','State']} rows={(desk.alerts||[]).map(a=>[a.symbol,a.direction,money(a.price),a.triggered?'Triggered':'Watching'])} empty="No price alerts set."/></article><article><h2>Notifications</h2>{desk.notifications?.length?desk.notifications.map(n=><p key={n.id}>{n.message}</p>):<p className="empty">Fill and price notifications appear here.</p>}</article></>:<article><h2>Paper leaderboard</h2><Grid headers={['Rank','Account','Equity','Return']} rows={rank.map((r,i)=>[i+1,r.email,money(r.equity),((r.equity/100000-1)*100).toFixed(2)+'%'])} empty="Waiting for accounts…"/></article>}</div>}
 <footer>PaperTrade Pro <span>By <a href="https://jessiebdev.xyz/">JessieB</a></span></footer></main></>
}
