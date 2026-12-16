import csv,io,json,os,pathlib,tempfile,threading,unittest
from urllib.error import HTTPError
from urllib.request import Request,urlopen
from app import server
FIELDS="Date,Instrument Name,Symbol,Expiry Date,Option Type,Strike Price,Open,High,Low,Close,Volume(Lots),Open Interest(Lots)".split(",")
def fixture(d, rows):
    out=io.StringIO();w=csv.writer(out);w.writerow(FIELDS)
    for row in rows:w.writerow([d]+row)
    return out.getvalue()
MINI=["OPTFUT","NATGASMINI","23DEC2026","PE","330","10","12","8","9","100","20"]
STD=["OPTFUT","NATURALGAS","23DEC2026","PE","330","13","15","11","12","100","20"]
GAP=["OPTFUT","NATURALGAS","23DEC2026","CE","330","","","","3.5","0","0"]
LITE=["FUTCOM","NATGASLITE","25JAN2027","-","0","360","370","358","369","20","40"]
class DailyFlow(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.s=server(self.tmp.name+"/test.sqlite",0)
        threading.Thread(target=self.s.serve_forever,daemon=True).start()
        self.addCleanup(self.s.server_close);self.addCleanup(self.s.shutdown)
    def call(self,p,x=None):
        b=None if x is None else json.dumps(x).encode()
        with urlopen(Request(f"http://127.0.0.1:{self.s.server_port}/api/{p}",data=b,headers={"Content-Type":"application/json"} if b else {}),timeout=10) as r:return json.load(r)
    def import_(self,s):return self.call("mcx-import",{"csv":s,"file":"exchange.csv"})
    def chart(self,s,start="2026-10-01",end="2026-12-31",side="PE"):
        return self.call("daily-chart",dict(symbol=s,instrument="OPTFUT",expiry="2026-12-23",side=side,strike=330000000,start=start,end=end))
    def test_backfill_preserves_november_and_contract_identity(self):
        nov=fixture("18 Nov 2026",[MINI,STD,GAP]);oct_=fixture("14 Oct 2026",[MINI,STD])
        self.assertEqual(self.import_(nov)["inserted"],3)
        prior=self.chart("NATGASMINI","2026-11-01","2026-11-30")
        self.assertEqual(self.import_(oct_)["inserted"],2)
        self.assertEqual(self.chart("NATGASMINI","2026-11-01","2026-11-30"),prior)
        self.assertEqual(self.import_(nov)["duplicates_skipped"],3)
        self.assertEqual(self.chart("NATURALGAS")[0][4],12000000)
        self.assertEqual(self.chart("NATGASMINI")[0][4],9000000)
        self.assertEqual(self.chart("NATURALGAS",side="CE"),[["2026-11-18",None,None,None,3500000,0,0]])
        self.assertEqual(self.import_(fixture("21 Dec 2026",[LITE]))["inserted"],1)
        self.assertEqual({r[0] for r in self.call("daily-state")["contracts"]},{"NATGASMINI","NATURALGAS","NATGASLITE"})
        with self.assertRaises(HTTPError):self.import_(fixture("21 Dec 2026",[[MINI[0],"NATGASLITE",*MINI[2:]]]))
    def test_conflicts_preserved_and_no_intraday_fallback(self):
        old=fixture("18 Nov 2026",[MINI]);self.import_(old)
        alt=MINI.copy();alt[8]="10"
        self.assertEqual(self.import_(fixture("18 Nov 2026",[alt]))["conflicts_preserved"],1)
        self.assertEqual(self.chart("NATGASMINI")[0][4],9000000)
        with self.assertRaises(HTTPError):self.import_(fixture("19 Nov 2026",[MINI,alt]))
        self.assertEqual(len(self.chart("NATGASMINI")),1)
        r=self.call("run",dict(symbol="NOV 330 PE",start="2026-11-01",end="2026-11-30",lookback=3,fee="0"))
        self.assertEqual(r["status"],"Queued")
        import time
        for _ in range(10):
            job=self.call("state").get("job",{})
            if job.get("status")=="Failed":break
            time.sleep(.05)
        self.assertEqual(job["status"],"Failed")
        self.assertFalse(self.call("state")["runs"])
    @unittest.skipUnless(os.getenv("MCX_PUBLIC_CSV"),"Provide the official Dec 10 CSV to rerun this test")
    def test_real_official_export(self):
        data=pathlib.Path(os.environ["MCX_PUBLIC_CSV"]).read_text(encoding="utf-8-sig")
        first=self.import_(data);again=self.import_(data)
        self.assertEqual((first["inserted"],first["missing_ohlc"],again["inserted"],again["duplicates_skipped"]),(1076,858,0,1076))
        mini=self.chart("NATGASMINI");std=self.chart("NATURALGAS")
        self.assertTrue(mini and std and mini!=std)
        self.assertEqual(mini[0][0],"2026-12-10")
        self.assertEqual(first["conflicts_preserved"],0)
        self.assertEqual(first["ignored_other_products"],16733)
        self.assertIn("MCX website CSV",first["source"])
        print("OFFICIAL: 1076 rows, 858 incomplete OHLC, 1076 duplicate skips; standard and Mini 330 PE isolated.")
if __name__=="__main__":unittest.main()
