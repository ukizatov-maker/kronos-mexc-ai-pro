import os,time,json,threading,sys,math
from urllib.request import urlopen,Request
from urllib.parse import urlsplit,parse_qs
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
os.environ['OMP_NUM_THREADS']='1'
os.environ['MKL_NUM_THREADS']='1'
state={'status':'Загрузка модели','market':[],'rows':{},'error':''}
lock=threading.Lock()
queue=['SOL_USDT','BTC_USDT','ETH_USDT','XRP_USDT']
def get(path):
 with urlopen(Request('https://contract.mexc.com/api/v1/contract/'+path,headers={'User-Agent':'Mozilla/5.0'}),timeout=15) as r:j=json.load(r)
 if not j.get('success'):raise ValueError(str(j)[:150])
 return j['data']
def worker():
 try:
  sys.path.insert(0,os.path.join(os.path.dirname(__file__),'Kronos'))
  import torch,pandas as pd
  from model import Kronos,KronosTokenizer,KronosPredictor
  torch.set_num_threads(1)
  tokenizer=KronosTokenizer.from_pretrained('NeoQuasar/Kronos-Tokenizer-2k')
  model=Kronos.from_pretrained('NeoQuasar/Kronos-mini')
  model.eval();tokenizer.eval()
  predictor=KronosPredictor(model,tokenizer,device='cpu',max_context=2048)
  state['status']='Модель загружена'
  print('KRONOS MINI LOADED',flush=True)
 except Exception as e:
  state['status']='Ошибка модели';state['error']=str(e);print(repr(e),flush=True);return
 i=0
 while True:
  try:
   if i%20==0 or not state['market']:
    detail=get('detail');active={x['symbol'] for x in detail if x.get('quoteCoin')=='USDT' and x.get('state')==0}
    tick=get('ticker');tick.sort(key=lambda x:float(x.get('amount24') or 0),reverse=True)
    state['market']=[x['symbol'] for x in tick if x['symbol'] in active]
   with lock:s=queue.pop(0) if queue else state['market'][i%len(state['market'])]
   if s not in state['market']:continue
   state['status']='Прогноз '+s
   k=get('kline/'+s+'?interval=Min60')
   df=pd.DataFrame({a:k[a] for a in ['open','high','low','close']})
   df['timestamps']=pd.to_datetime(k['time'],unit='s')
   df=df.sort_values('timestamps').drop_duplicates('timestamps')
   df=df[df.timestamps+pd.Timedelta(hours=1)<=pd.Timestamp.utcnow().tz_localize(None)].tail(96).reset_index(drop=True)
   if len(df)<48:raise ValueError('Недостаточно свечей')
   if not (df.timestamps.diff().dropna()==pd.Timedelta(hours=1)).all():raise ValueError('Пропуски свечей')
   future=pd.Series(pd.date_range(df.timestamps.iloc[-1]+pd.Timedelta(hours=1),periods=24,freq='h'))
   with torch.inference_mode():pred=predictor.predict(df=df[['open','high','low','close']],x_timestamp=df.timestamps,y_timestamp=future,pred_len=24,T=1.0,top_p=.9,sample_count=1)
   prices=[float(x) for x in pred.close];p=float(df.close.iloc[-1])
   if not all(math.isfinite(x) and x>0 for x in prices+[p]):raise ValueError('Некорректный прогноз')
   row={'symbol':s,'base':p,'prices':prices,'time':time.time(),'anchor':int((df.timestamps.iloc[-1]+pd.Timedelta(hours=1)).timestamp()),'history':[float(x) for x in df.close.tail(24)]}
   with lock:state['rows'][s]=row;state['error']=''
   print('FORECAST',s,p,prices[-1],flush=True)
  except Exception as e:state['error']=str(e)[:200];print(repr(e),flush=True)
  i+=1;time.sleep(5)
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>KRONOS MEXC AI PRO</title><style>body{background:#101827;color:#eee;font:16px system-ui;padding:15px;max-width:700px;margin:auto}article,section{background:#202d40;padding:12px;border-radius:12px;margin:10px 0}input,button{font:inherit;padding:8px;max-width:95%}small{color:#b9c5d6}</style><h2>KRONOS MEXC AI PRO</h2><p id="status"></p><section><input id="q" placeholder="SOL_USDT"><button id="go">Запросить прогноз</button><p id="msg"></p></section><div id="rows"></div><small>Настоящая Kronos-mini, CPU. Одна прогнозная траектория, не вероятность. База — последняя закрытая часовая свеча. Прогнозы последовательные, могут устаревать. Не торговая рекомендация.</small><script>
const $=x=>document.getElementById(x);const f=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:10});$('go').onclick=async()=>{let s=$('q').value.toUpperCase().trim();if(!s.includes('_'))s+='_USDT';let r=await fetch('/queue?s='+encodeURIComponent(s));$('msg').textContent=await r.text()};async function load(){try{let r=await fetch('/api');let d=await r.json();$('status').textContent=d.status+' | Рынок: '+d.market.length+' | Прогнозов: '+Object.keys(d.rows).length+' '+d.error;$('rows').replaceChildren();for(let x of Object.values(d.rows).sort((a,b)=>b.time-a.time)){let e=document.createElement('article');let change=(x.prices[23]/x.base-1)*100;e.textContent=x.symbol+' | '+(change>.5?'LONG':change<-.5?'SHORT':'WAIT')+' | База '+f(x.base)+' | '+new Date(x.anchor*1000).toLocaleString()+' | '+[1,4,12,24].map(h=>h+'ч: '+f(x.prices[h-1])+' ('+f((x.prices[h-1]/x.base-1)*100)+'%)').join(' | ');$('rows').append(e)}}catch(e){$('status').textContent='Ошибка связи: '+e.message}}load();setInterval(load,10000)
</script></html>"""
class H(BaseHTTPRequestHandler):
 def do_HEAD(self):self.reply(False)
 def do_GET(self):self.reply(True)
 def reply(self,body):
  u=urlsplit(self.path);p=u.path
  if p=='/':d=HTML.encode();m='text/html; charset=utf-8'
  elif p=='/api':
   with lock:d=json.dumps(state,allow_nan=False).encode()
   m='application/json'
  elif p=='/health':d=b'ok';m='text/plain'
  elif p=='/queue':
   s=parse_qs(u.query).get('s',[''])[0]
   with lock:
    if s in state['market']:
     if s not in queue and len(queue)<20:queue.append(s)
     msg='Запрос принят или уже в очереди'
    else:msg='Токен не найден или рынок ещё загружается'
   d=msg.encode();m='text/plain; charset=utf-8'
  else:self.send_error(404);return
  self.send_response(200);self.send_header('Content-Type',m);self.send_header('Content-Length',str(len(d)));self.send_header('Cache-Control','no-store');self.end_headers()
  if body:self.wfile.write(d)
if __name__=='__main__':
 threading.Thread(target=worker,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),H).serve_forever()
