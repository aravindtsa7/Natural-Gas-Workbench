"""Public MCX website CSV. Daily exchange observations, never intraday execution."""
import csv, hashlib, io, re, datetime as dt
from decimal import Decimal, InvalidOperation
from contextlib import closing
from pathlib import PurePath

PRODUCTS={"NATURALGAS":1250,"NATGASMINI":250,"NATGASLITE":500}
HEADERS={"Date","Instrument Name","Symbol","Expiry Date","Option Type","Strike Price",
         "Open","High","Low","Close","Volume(Lots)","Open Interest(Lots)"}
MONTHS="JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()
NULLS={"","-","--","NA","N/A"}
def dmy(value):
    match=re.fullmatch(r"(\d{1,2})\s*([A-Za-z]{3})\s*(\d{4})",value.strip())
    if not match:raise ValueError("Unsupported date format in the MCX export.")
    day,month,year=match.groups()
    return dt.date(int(year),MONTHS.index(month.upper())+1,int(day)).isoformat()
def fixed(value,required=False):
    s=value.strip().upper()
    if s in NULLS and not required:return None
    try:
        n=Decimal(s)
        if n.is_finite() and 0<=n<Decimal("1000000000") and n==n.quantize(Decimal(".000001")):
            return int(n*1_000_000)
    except InvalidOperation:
        pass
    raise ValueError("Invalid price in the MCX export.")
def count(value):
    x=value.strip()
    if x in NULLS:return None
    if not re.fullmatch(r"\d{1,12}",x):raise ValueError("Invalid lots count in the MCX export.")
    return int(x)
def ingest(store,text,name):
    if not isinstance(text,str) or len(text.encode("utf-8"))>8_000_000:raise ValueError("CSV exceeds 8 MB.")
    rd=csv.DictReader(io.StringIO(text.lstrip("\ufeff"),newline=""))
    if not HEADERS.issubset(rd.fieldnames or ()) or len(set(rd.fieldnames))!=len(rd.fieldnames):
        raise ValueError("Use the MCX Bhavcopy Date Wise CSV export.")
    rows={}; ignored=0; seen=0
    for row in rd:
        seen+=1
        if seen>150000:raise ValueError("Too many rows; import one trading day at a time.")
        if None in row or any(row[k] is None for k in HEADERS):raise ValueError("Malformed CSV row.")
        symbol=row["Symbol"].strip().upper()
        if symbol not in PRODUCTS:ignored+=1; continue
        day,expiry=dmy(row["Date"]),dmy(row["Expiry Date"])
        instr,side=row["Instrument Name"].strip().upper(),row["Option Type"].strip().upper()
        if instr=="FUTCOM" and side in NULLS and fixed(row["Strike Price"]) in (None,0): side,strike="",0
        elif instr=="OPTFUT" and symbol!="NATGASLITE" and side in ("CE","PE"):
            strike=fixed(row["Strike Price"],True)
            if not strike:raise ValueError("Invalid option strike.")
        else:raise ValueError("Unknown product/contract combination; import stopped without writes.")
        if day>expiry:raise ValueError("Trading date is after contract expiry.")
        o,h,l,c=(fixed(row[k]) for k in ("Open","High","Low","Close"))
        volume,oi=count(row["Volume(Lots)"]),count(row["Open Interest(Lots)"])
        if volume and None in (o,h,l,c):raise ValueError("Traded row is missing an OHLC field.")
        if None not in (o,h,l,c) and not l<=min(o,c)<=max(o,c)<=h:raise ValueError("Inconsistent OHLC in the MCX export.")
        key=(symbol,instr,expiry,side,strike,day)
        val=(o,h,l,c,volume,oi)
        if key in rows and rows[key]!=val:raise ValueError("Conflicting contract/day within the file; no writes.")
        rows[key]=val
    if not rows:raise ValueError("No Natural Gas rows found in this file.")
    display=re.sub(r"[^a-zA-Z0-9._ -]","_",PurePath(str(name).replace("\\","/")).name)[:120] or "bhavcopy.csv"
    digest=hashlib.sha256(text.encode("utf-8")).hexdigest()
    with closing(store.db()) as db, db:
        # Lock reads against the next importer before checking for old values.
        db.execute("begin immediate")
        inserted=skipped=conflicts=0
        for key,val in rows.items():
            old=db.execute("select o,h,l,c,volume,oi from mcx_daily where (symbol,instrument,expiry,side,strike,trade_date)=(?,?,?,?,?,?)",key).fetchone()
            if old is None:
                db.execute("insert into mcx_daily values (?,?,?,?,?,?,?,?,?,?,?,?,?)",key+val+(digest,));inserted+=1
            elif old==val:skipped+=1
            else:conflicts+=1
        result={"source":"MCX website CSV","interval":"1D","file":display,"sha256":digest,"inserted":inserted,"duplicates_skipped":skipped,"conflicts_preserved":conflicts,
                "missing_ohlc":sum(None in v[:4] for v in rows.values()),"ignored_other_products":ignored,
                "from":min(k[-1] for k in rows),"to":max(k[-1] for k in rows)}
        import json
        db.execute("insert into mcx_imports(detail) values (?)",(json.dumps(result),))
        return result
def init(db):
    db.executescript("""
    create table if not exists mcx_daily(symbol text,instrument text,expiry text,side text,strike integer,trade_date text,
        o integer,h integer,l integer,c integer,volume integer,oi integer,digest text,
        primary key(symbol,instrument,expiry,side,strike,trade_date));
    create table if not exists mcx_imports(id integer primary key,detail text not null);
    """)
def state(store):
    import json
    with closing(store.db()) as c:
        contracts=c.execute("""select symbol,instrument,expiry,side,strike,count(*) from mcx_daily
                              group by symbol,instrument,expiry,side,strike order by symbol,instrument,expiry,side,strike""").fetchall()
        logs=[json.loads(r[0]) for r in c.execute("select detail from mcx_imports order by id desc limit 30")]
    return {"contracts":contracts,"imports":logs}
def chart(store,x):
    from app import days
    days(x["start"],x["end"])
    query=(x["symbol"],x["instrument"],x["expiry"],x["side"],int(x["strike"]),x["start"],x["end"])
    with closing(store.db()) as db:
        return db.execute("""select trade_date,o,h,l,c,volume,oi from mcx_daily
            where (symbol,instrument,expiry,side,strike)=(?,?,?,?,?) and trade_date between ? and ? order by trade_date""",query).fetchall()
