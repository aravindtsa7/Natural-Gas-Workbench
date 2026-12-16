import json, tempfile, threading, time, unittest
from urllib.error import HTTPError
from urllib.request import urlopen, Request
from app import Store, server

class UserFlow(unittest.TestCase):
    def test_http_data_chart_strategy_replay(self):
        with tempfile.TemporaryDirectory() as folder:
            db=folder+"/test.sqlite"
            s=server(db,0); base=f"http://127.0.0.1:{s.server_port}"
            th=threading.Thread(target=s.serve_forever,daemon=True); th.start()
            def call(path,d=None):
                b=None if d is None else json.dumps(d).encode()
                req=Request(base+path,data=b,headers={"Content-Type":"application/json"} if b else {})
                with urlopen(req,timeout=5) as r:return json.load(r)
            try:
                with urlopen(base) as r: self.assertIn(b"View Chart",r.read())
                nov=dict(start="2026-11-01",end="2026-11-30",kind="Both")
                octo=dict(start="2026-10-01",end="2026-10-31",kind="Both")
                n=call("/api/load",nov)["inserted"]; self.assertEqual(n,756)
                initial=call("/api/state")["coverage"]; self.assertEqual(len(initial),3)
                self.assertEqual(call("/api/load",octo)["inserted"],792)
                self.assertEqual(call("/api/load",nov)["duplicates_skipped"],756)
                self.assertEqual(len(call("/api/state")["coverage"]),6)
                chart=dict(symbol="NOV 330 CE",start="2026-11-04",end="2026-11-04")
                bars=call("/api/chart",chart); self.assertEqual(len(bars),12)
                self.assertTrue(all(l<=min(o,c)<=max(o,c)<=h for _,o,h,l,c in bars))
                x=call("/api/load",dict(start="2026-11-30",end="2026-12-02",kind="Futures"))
                self.assertEqual(x["unavailable_dates"],["2026-12-01","2026-12-02"])
                self.assertEqual(x["status"],"Partial")
                with self.assertRaises(HTTPError) as bad:call("/api/chart",dict(chart,symbol="UNVERIFIED"))
                self.assertEqual(bad.exception.code,400)
                self.assertEqual(call("/api/run",dict(nov,symbol="NOV 330 CE",lookback=3,fee="0.10"))["status"],"Queued")
                for _ in range(60):
                    state=call("/api/state"); job=state["job"]
                    if job["status"]!="Running":break
                    time.sleep(.05)
                self.assertEqual(job["status"],"Complete")
                run=state["runs"][0];trades=run["result"]["trades"]
                self.assertGreater(len(trades),0)
                self.assertTrue(all(t["entry"]>t["signal"] and t["exit"]>t["entry"] and t["net"]==t["gross"]-10 for t in trades))
                replay=call("/api/replay",{"id":run["id"]})
                self.assertEqual(replay["result"],run["result"]); self.assertEqual(replay["broker_orders"],0)
                self.assertEqual(Store(db).state()["runs"][0],run)
                self.assertEqual(Store(db).state()["replays"][0],replay)
                print(f"EVIDENCE november={n}; october=792; duplicate_rows=0; candle_rows={len(bars)}; trades={len(trades)}; replay_match=yes; broker_orders=0")
            finally:
                s.shutdown();s.server_close();th.join(3)

if __name__=="__main__":unittest.main(verbosity=2)

