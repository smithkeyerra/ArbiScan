import os,time,threading,concurrent.futures
import ccxt
from flask import Flask,jsonify,send_from_directory
app=Flask(__name__)
coins='BTC ETH SOL XRP DOGE ADA LTC BCH LINK AVAX DOT XLM UNI AAVE ATOM ETC FIL NEAR ALGO ICP HBAR SUI SHIB PEPE BONK TRX XTZ EOS CRV COMP MKR SNX GRT LDO OP ARB INJ SEI TIA WIF JUP RENDER FET BAT ZRX ENJ MANA SAND APT IMX'.split()
fees={'coinbase':.006,'kraken':.004,'gemini':.004,'cryptocom':.0075,'bitstamp':.004}
state={'status':'Starting','rows':[],'history':[]}; lock=threading.Lock()
def fetch_exchange(name):
    out={}; errors=[]
    try:
        ex=getattr(ccxt,name)({'enableRateLimit':True,'timeout':8000}); ex.load_markets()
        for coin in coins:
            pair=coin+'/USD'
            if pair not in ex.markets or not ex.markets[pair].get('spot') or ex.markets[pair].get('active') is False: continue
            try:
                start=time.time(); b=ex.fetch_order_book(pair); end=time.time()
                if end-start<=3 and b['asks'] and b['bids']: out[coin]=(end,b)
            except Exception as e: errors.append(pair+': '+type(e).__name__)
    except Exception as e: errors.append(type(e).__name__)
    return name,out,errors
# Compare only recent, closely timed snapshots; no execution or account credentials.
def fill(levels,amount,buy):
    total=0
    for p,q,*_ in levels:
        if p<=0 or q<=0: continue
        take=min(q,amount/p if buy else amount); total+=take if buy else take*p; amount-=take*p if buy else take
        if amount<1e-9:return total
    return None
def worker(name):
    global state
    ex=getattr(ccxt,name)({'enableRateLimit':True,'timeout':8000});
    while True:
        try:
            ex.load_markets()
            for coin in coins:
                pair=coin+'/USD'
                if pair not in ex.markets or not ex.markets[pair].get('spot') or ex.markets[pair].get('active') is False:continue
                try:
                    t=time.time(); b=ex.fetch_order_book(pair); now=time.time()
                    if now-t>3 or not b['asks'] or not b['bids']:continue
                    with lock: books[(name,coin)]=(now,b)
                except Exception as e:
                    with lock: errors[name]=str(e)[:150]
            time.sleep(2)
        except Exception as e:
            with lock: errors[name]=str(e)[:150]
            time.sleep(30)
books={};errors={}
def calculate():
    while True:
        now=time.time(); rows=[]
        with lock: snap=dict(books); err=dict(errors)
        for (a,c),(ta,x) in snap.items():
            if now-ta>5:continue
            for b in fees:
                if a==b or (b,c) not in snap:continue
                tb,y=snap[b,c]
                if now-tb>5 or abs(ta-tb)>2:continue
                best=None
                for budget in (50,100,250,500):
                    q=fill(x['asks'],budget/(1+fees[a]),True)
                    if not q:continue
                    cash=fill(y['bids'],q,False)
                    if cash is None:continue
                    net=cash*(1-fees[b])-budget-2-budget*.001
                    r=dict(coin=c,buy=a,sell=b,budget=budget,net=round(net,4),buy_price=budget/(1+fees[a])/q,sell_price=cash/q)
                    if best is None or net>best['net']:best=r
                if best:rows.append(best)
        rows.sort(key=lambda r:r['net'],reverse=True)
        with lock:
            state.update(status='Scanning public markets',updated=now,rows=rows[:100],errors=err, fresh_books=sum(now-t<5 for t,b in snap.values()))
            for r in rows:
                if r['net']>=1:state['history'].insert(0,dict(r,time=now))
            state['history']=state['history'][:100]
        time.sleep(2)
@app.route('/')
def home():return send_from_directory('.', 'index.html')
@app.route('/api/results')
def results():
    with lock:return jsonify(state)
for name in fees:threading.Thread(target=worker,args=(name,),daemon=True).start()
threading.Thread(target=calculate,daemon=True).start()
if __name__=='__main__':app.run(host='0.0.0.0',port=int(os.environ.get('PORT',8080)))
