"""Local Natural Gas Workbench with read-only Dhan market-data charts."""
import argparse, datetime as dt, hashlib, json, math, os, pathlib, sqlite3, threading
from contextlib import closing
from decimal import Decimal, ROUND_HALF_UP
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
from concurrent.futures import ThreadPoolExecutor
import acceptance_db as acceptance_storage
import mcx_daily
import dhan_auth
import dhan_chart
import research_backtest
import multi_session_research
import data_library
import strategy_compare
import research_validation
import paper_replay
import live_paper
import live_history_paper

VERSION = "Range Breakout demo-v1"
SYMBOLS = ("NOV FUT","NOV 330 CE","NOV 330 PE","OCT FUT","OCT 330 CE","OCT 330 PE")
D0,D1=dt.date(2026,10,1),dt.date(2026,11,30)
def days(a,b):
    a,b=dt.date.fromisoformat(a),dt.date.fromisoformat(b)
    if not 0 <= (b-a).days <= 92: raise ValueError("Choose up to 93 calendar days.")
    return [a+dt.timedelta(days=i) for i in range((b-a).days+1)]
def paise(n):
    p=Decimal(str(n))
    if not p.is_finite() or not 0<=p<=100000: raise ValueError("Invalid fee")
    return int((p*100).quantize(Decimal("1"),rounding=ROUND_HALF_UP))
def calculate(bars, config):
    if config["strategy"] != VERSION: raise ValueError("Unknown strategy version.")
    n,fee=config["lookback"],config["fee"]
    trades=[]; gaps=[]
    for day in sorted({b[0][:10] for b in bars}):
        r=[b for b in bars if b[0][:10]==day]
        if len(r)!=12 or any(dt.datetime.fromisoformat(b[0])-dt.datetime.fromisoformat(a[0])!=dt.timedelta(minutes=5) for a,b in zip(r,r[1:])):
            gaps.append(day); continue
        for i in range(n,len(r)-2):
            if r[i][4] > max(b[2] for b in r[i-n:i]):
                entry,exit=r[i+1],r[-1]
                gross=exit[1]-entry[1]
                trades.append({"signal":r[i][0],"entry":entry[0],"exit":exit[0],"entry_price":entry[1],"exit_price":exit[1],"gross":gross,"net":gross-fee})
                break
    return {"trades":trades,"net":sum(t["net"] for t in trades),"skipped_sessions":gaps,"unit":"paise per unit"}

class Store:
    def __init__(self,path,*,acceptance=None):
        self.path=path
        self.acceptance=acceptance
        with closing(self.db()) as c:
            if acceptance is None and c.execute("pragma application_id").fetchone() == (acceptance_storage.APPLICATION_ID,):
                raise acceptance_storage.IsolationError("Open this database only with its dedicated acceptance server.")
            c.executescript("""
            create table if not exists candle(symbol text, ts text, o integer, h integer, l integer, c integer, primary key(symbol,ts));
            create table if not exists imports(id integer primary key, detail text not null);
            create table if not exists runs(id integer primary key, settings text, data text, fingerprint text, result text);
            create table if not exists replays(id integer primary key, run_id integer, result text);
            """)
            mcx_daily.init(c)
            dhan_chart.init(c)
            research_backtest.init(c)
            multi_session_research.init(c)
            strategy_compare.init(c)
            research_validation.init(c)
            paper_replay.init(c)
            live_paper.init(c)
    def db(self):
        if self.acceptance is not None:
            return self.acceptance.connect()
        return sqlite3.connect(self.path,timeout=10)
    def load(self,a,b,kind="Both"):
        if kind not in ("Both","Futures","Options"): raise ValueError("Unknown dataset type.")
        insert=[]; unavailable=[]
        for day in days(a,b):
            if day.weekday()>=5:continue
            if not D0<=day<=D1:
                unavailable.append(day.isoformat());continue
            for j,sym in enumerate(SYMBOLS):
                if not sym.startswith(day.strftime("%b").upper()+" "): continue
                if (kind=="Futures" and not sym.endswith("FUT")) or (kind=="Options" and sym.endswith("FUT")): continue
                prices=[(33000 if sym.endswith("FUT") else 850+j*15)+day.day+
                         i*6+round(25*math.sin(i*.65+j+day.day)) for i in range(13)]
                for i,(op,cl) in enumerate(zip(prices,prices[1:])):
                    m=9*60+15+5*i
                    ts=f"{day}T{m//60:02d}:{m%60:02d}:00+05:30"
                    insert.append((sym,ts,op,max(op,cl)+2,min(op,cl)-2,cl))
        with closing(self.db()) as c,c:
            count=c.executemany("insert or ignore into candle values (?,?,?,?,?,?)",insert).rowcount
            x={"from":a,"to":b,"source":"SYNTHETIC","inserted":count,"duplicates_skipped":len(insert)-count,"unavailable_dates":unavailable,
               "status":"Partial" if unavailable and insert else ("Unavailable" if unavailable else ("Checked" if not count else "Loaded"))}
            c.execute("insert into imports(detail) values (?)",(json.dumps(x),))
        return x
    def bars(self,s,a,b):
        if s not in SYMBOLS: raise ValueError("Select a known demo contract.")
        days(a,b)
        with closing(self.db()) as c:
            return c.execute("select ts,o,h,l,c from candle where symbol=? and ts>=? and ts<=? order by ts",(s,a+"T00",b+"T99")).fetchall()
    def run(self,s,a,b,n,fee):
        rows=self.bars(s,a,b); n=int(n)
        if not rows: raise ValueError("Load candles for this contract and range first.")
        if not 2<=n<=8: raise ValueError("Lookback must be 2 to 8 bars.")
        cfg={"symbol":s,"start":a,"end":b,"lookback":n,"fee":paise(fee),"strategy":VERSION,"source":"SYNTHETIC"}
        result=calculate(rows,cfg); snap=json.dumps(rows,separators=(",",":")); digest=hashlib.sha256(snap.encode()).hexdigest()
        with closing(self.db()) as c,c:
            rid=c.execute("insert into runs(settings,data,fingerprint,result) values (?,?,?,?)",(json.dumps(cfg),snap,digest,json.dumps(result))).lastrowid
        return {"id":rid,"settings":cfg,"result":result,"fingerprint":digest}
    def replay(self,rid):
        with closing(self.db()) as c,c:
            r=c.execute("select settings,data,fingerprint,result from runs where id=?",(int(rid),)).fetchone()
            if not r:raise ValueError("Select a saved run.")
            if hashlib.sha256(r[1].encode()).hexdigest()!=r[2]:raise ValueError("Snapshot failed verification.")
            result=calculate(json.loads(r[1]),json.loads(r[0]))
            if result != json.loads(r[3]):raise ValueError("Replay differed from saved result.")
            x={"run_id":rid,"mode":"OFFLINE PAPER REPLAY","broker_orders":0,"result":result}
            c.execute("insert into replays(run_id,result) values (?,?)",(rid,json.dumps(x)))
        return x
    def state(self):
        with closing(self.db()) as c:
            return {"symbols":SYMBOLS,
                "coverage":c.execute("select symbol,min(ts),max(ts),count(*) from candle group by symbol order by symbol").fetchall(),
                "imports":[json.loads(a[0]) for a in c.execute("select detail from imports order by id desc limit 30")],
                "replays":[json.loads(a[0]) for a in c.execute("select result from replays order by id desc limit 20")],
                "runs":[{"id":i,"settings":json.loads(s),"fingerprint":f,"result":json.loads(r)} for i,s,f,r in
                    c.execute("select id,settings,fingerprint,result from runs order by id desc limit 100")]}

def server(db,port,*,live_feed=None,live_clock=None,auth=None,acceptance_db=None,experimental_historical_paper=False):
    acceptance=None
    if acceptance_db is not None:
        if db is not None or experimental_historical_paper is not True:
            raise ValueError("Experimental acceptance requires its own database and an enabled server flag.")
        acceptance=acceptance_storage.AcceptanceDatabase(acceptance_db)
        db=acceptance.path
    try:
        store=Store(db,acceptance=acceptance)
        dhan_pacer=dhan_chart.FetchPacer()
        auth=auth if auth is not None else dhan_auth.DhanAuth.from_env()
        live_dashboard=live_paper.Dashboard(store,live_feed,live_clock,auth=auth,history_pacer=dhan_pacer,
                                          experimental=acceptance is not None)
    except BaseException:
        if acceptance is not None:
            acceptance.close()
        raise
    lock=threading.Lock(); pool=ThreadPoolExecutor(max_workers=1); active=[]
    dhan_lock=threading.Lock()
    from http.server import BaseHTTPRequestHandler
    class Handler(BaseHTTPRequestHandler):
        def output(self,x,code=200,*,no_store=False):
            raw=json.dumps(x,allow_nan=False).encode();self.send_response(code)
            self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(raw)))
            if no_store:self.send_header("Cache-Control","no-store")
            self.end_headers();self.wfile.write(raw)
        def log_request(self,code="-",size="-"):
            if not getattr(self,"path","").startswith(("/api/dhan-","/api/research-live-paper-")):
                super().log_request(code,size)
        def stream_dhan_batch(self,batch):
            contract,dates,diagnostics=batch
            self.close_connection=True
            self.send_response(200)
            self.send_header("Content-Type","application/x-ndjson; charset=utf-8")
            self.send_header("Cache-Control","no-store")
            self.send_header("Connection","close")
            self.end_headers()
            try:
                for event in dhan_chart.stream_batch(store,contract,dates,auth,dhan_pacer,diagnostics=diagnostics):
                    self.wfile.write((json.dumps(event,allow_nan=False)+"\n").encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError):
                pass
        def snapshot_post(self):
            research=self.path.startswith("/api/research-")
            def respond(body,code=200):
                return self.output(body,code,no_store=True)
            hosts=self.headers.get_all("Host",[])
            port=self.server.server_port
            if len(hosts)!=1 or hosts[0] not in (f"127.0.0.1:{port}",f"localhost:{port}"):
                return respond({"error":"Local app only."},403)
            if self.headers.get_all("Origin",[]) != ["http://"+hosts[0]]:
                feature="Research backtests" if research else "Dhan charts"
                return respond({"error":feature+" require a same-origin local request."},403)
            if len(self.headers.get_all("Content-Type",[]))!=1 or self.headers.get_content_type()!="application/json":
                return respond({"error":"JSON required."},415)
            try:
                lengths=self.headers.get_all("Content-Length",[])
                if len(lengths)!=1 or not lengths[0].isascii() or not lengths[0].isdecimal() or self.headers.get("Transfer-Encoding"):
                    raise ValueError("Invalid request framing.")
                size=int(lengths[0])
                if not 0<size<=8192:
                    raise ValueError("Invalid request size.")
                x=dhan_chart.read_request(self.rfile.read(size))
                if self.path=="/api/research-library":
                    return respond(data_library.view(store,x))
                if self.path.startswith("/api/research-compare-"):
                    return respond(strategy_compare.dispatch(store,self.path,x))
                if self.path.startswith("/api/research-validation-"):
                    return respond(research_validation.dispatch(store,self.path,x))
                if self.path.startswith("/api/research-paper-"):
                    return respond(paper_replay.dispatch(store,self.path,x))
                if self.path.startswith("/api/research-live-paper-"):
                    return respond(live_paper.dispatch(live_dashboard,self.path,x))
                if self.path.startswith("/api/research-multi-"):
                    return respond(multi_session_research.dispatch(store,self.path,x))
                if research:
                    return respond(research_backtest.dispatch(store,self.path,x))
                if self.path=="/api/dhan-status" and not x:
                    return respond(auth.status())
                if self.path=="/api/dhan-contracts" and not x:
                    return respond(dhan_chart.catalog())
                if self.path=="/api/dhan-saved" and not x:
                    return respond(dhan_chart.list_saved(store))
                if self.path=="/api/dhan-coverage" and not x:
                    return respond(dhan_chart.saved_coverage(store))
                if self.path=="/api/dhan-chart" and set(x)=={"id"}:
                    return respond(dhan_chart.view_saved(store,x["id"]))
                if self.path=="/api/dhan-load":
                    with dhan_lock:
                        result=dhan_chart.load(store,x,dhan_pacer,auth)
                    return respond(result)
                if self.path=="/api/dhan-range":
                    batch=dhan_chart.prepare_batch(x)
                    with dhan_lock:
                        return self.stream_dhan_batch(batch)
                return respond({"error":"Unknown Dhan chart action or fields."},400)
            except (dhan_chart.ChartError,research_backtest.BacktestError) as exc:
                return respond({"error":str(exc)},exc.status)
            except (ValueError,RecursionError):
                return respond({"error":"Invalid research backtest input." if research else "Invalid Dhan chart input."},400)
            except (TypeError,KeyError):
                if research:return respond({"error":"Could not read the research snapshot or report."},409)
                raise
            except acceptance_storage.IsolationError as exc:
                return respond({"error":str(exc)},503)
            except (sqlite3.Error,ArithmeticError):
                return respond({"error":"Could not complete the research backtest." if research else "Could not complete the Dhan chart snapshot."},500)
        def do_GET(self):
            if self.path=="/":
                page=pathlib.Path(__file__).with_name("index.html").read_bytes()
                self.send_response(200);self.send_header("Content-Type","text/html; charset=utf-8")
                self.send_header("Cache-Control","no-store")
                self.send_header("Content-Length",str(len(page)));self.end_headers();self.wfile.write(page)
            elif self.path in ("/api/daily-state","/api/state"):
                try:
                    self.read_state()
                except acceptance_storage.IsolationError as exc:
                    self.output({"error":str(exc)},503,no_store=True)
            else:self.output({"error":"Not found."},404)
        def read_state(self):
            if self.path=="/api/daily-state":
                self.output(mcx_daily.state(store))
            else:
                state=store.state()
                with lock:
                    if active:
                        job=active[0];state["job"]={"status":"Running"}
                        if job.done():
                            try:state["job"]={"status":"Complete","result":job.result()}
                            except ValueError as e:state["job"]={"status":"Failed","error":str(e)}
                            except Exception:state["job"]={"status":"Failed","error":"Backtest could not finish."}
                self.output(state)
        def do_POST(self):
            if self.path.startswith(("/api/dhan-","/api/research-")):return self.snapshot_post()
            if self.headers.get("Host") not in (f"127.0.0.1:{self.server.server_port}",f"localhost:{self.server.server_port}"):
                return self.output({"error":"Local app only."},403)
            if self.headers.get_content_type()!="application/json":return self.output({"error":"JSON required."},415)
            origin=self.headers.get("Origin")
            if origin not in (None,"http://"+self.headers.get("Host")):return self.output({"error":"Cross-origin request blocked."},403)
            try:
                n=int(self.headers.get("Content-Length","0"))
                if not 0<n<=(12_000_000 if self.path=="/api/mcx-import" else 4096):raise ValueError("Invalid request size.")
                x=json.loads(self.rfile.read(n))
                if not isinstance(x,dict):raise ValueError("Invalid request.")
                if self.path=="/api/mcx-import":return self.output(mcx_daily.ingest(store,x["csv"],x.get("file","bhavcopy.csv")))
                if self.path=="/api/daily-chart":return self.output(mcx_daily.chart(store,x))
                if self.path=="/api/load":return self.output(store.load(x["start"],x["end"],x.get("kind","Both")))
                if self.path=="/api/chart":return self.output(store.bars(x["symbol"],x["start"],x["end"]))
                if self.path=="/api/replay":return self.output(store.replay(x["id"]))
                if self.path=="/api/run":
                    args=(x["symbol"],x["start"],x["end"],x["lookback"],x["fee"])
                    with lock:
                        if active and not active[0].done(): return self.output({"error":"A backtest is already running."},409)
                        active[:]=[pool.submit(store.run,*args)]
                    return self.output({"status":"Queued"},202)
                return self.output({"error":"Not found."},404)
            except ValueError as e: self.output({"error":str(e)},400)
            except (KeyError,TypeError,ArithmeticError): self.output({"error":"Invalid input or missing data. Check dates, contract, lookback and fees."},400)
            except acceptance_storage.IsolationError as exc: self.output({"error":str(exc)},503,no_store=True)
    class LocalServer(ThreadingHTTPServer):
        def server_close(self):
            try:
                live_dashboard.shutdown()
            except acceptance_storage.IsolationError:
                pass
            finally:
                if acceptance is not None:
                    pool.shutdown(wait=True,cancel_futures=True)
                    acceptance.close()
                super().server_close()
    try:
        return LocalServer(("127.0.0.1",port),Handler)
    except OSError:
        if acceptance is not None:
            acceptance.close()
        pool.shutdown(wait=False)
        raise
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--port",type=int,default=8502)
    databases=p.add_mutually_exclusive_group()
    databases.add_argument("--db")
    databases.add_argument("--historical-paper-acceptance-db")
    a=p.parse_args()
    acceptance=a.historical_paper_acceptance_db
    enabled=os.environ.get(live_history_paper.FLAG)=="1"
    if acceptance is not None and not enabled:
        p.error(f"Set {live_history_paper.FLAG}=1 to use a historical-paper acceptance database.")
    db=None if acceptance is not None else a.db if a.db is not None else "research-demo.sqlite"
    try:
        with server(db,a.port,acceptance_db=acceptance,experimental_historical_paper=enabled) as s:
            print(f"Open http://127.0.0.1:{s.server_port}",flush=True);s.serve_forever()
    except acceptance_storage.IsolationError as exc:
        p.error(str(exc))
