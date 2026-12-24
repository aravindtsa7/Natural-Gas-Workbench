// Executes the shipped UI in a browser-like global scope against the real
// local HTTP server. Does not test native browser layout.
const assert = require('node:assert/strict');
const vm = require('node:vm');

async function main() {
  const base = process.argv[2];
  const html = await fetch(base).then(r => {
    assert.equal(r.headers.get('cache-control'), 'no-store');
    return r.text();
  });
  const script = html.match(/<script>([\s\S]+)<\/script>/)[1];
  const nodes = new Map();
  const handlers = {};
  const requests = [];
  const dhanRequests = [];
  const statusRequests = [];
  const researchRequests = [];
  const paints = [];
  const ctx = {
    fillText() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {},
    fillRect(...rect) { paints.push(rect); }
  };
  function find(id) {
    if (!nodes.has(id)) nodes.set(id, {innerHTML:'', textContent:'', clientWidth:800, parentElement:{},
      getContext: () => ctx, addEventListener() {}});
    return nodes.get(id);
  }
  const g = vm.createContext({
    document: {querySelector: find, getElementById: id => find('#'+id),
      addEventListener: (type, listener) => handlers[type] = listener},
    fetch: (path, options) => {
      if (path.startsWith('/api/dhan-') && options?.method === 'POST') {
        const calls=path==='/api/dhan-status'?statusRequests:dhanRequests;
        calls.push({path, body: JSON.parse(options.body)});
        options = {...options, headers: {...options.headers, Origin: new URL(base).origin}};
      }
      if (path.startsWith('/api/research-') && options?.method === 'POST') {
        researchRequests.push({path, body: JSON.parse(options.body)});
        options = {...options, headers: {...options.headers, Origin: new URL(base).origin}};
      }
      const response = fetch(base + path, options);
      requests.push(response);
      return response;
    },
    setTimeout, clearTimeout, TextDecoder
  });
  vm.runInContext('Object.defineProperty(globalThis,"top",{value:globalThis,configurable:false})',g);
  vm.runInContext(script,g);
  assert.match(find('#nav').innerHTML,/Data Library/);
  assert.match(find('#screen').innerHTML,/Natural Gas overview/);
  const settle = () => new Promise(resolve => setTimeout(resolve,120));
  await Promise.all(requests);
  await settle();
  const click = act => handlers.click({target:{closest:() => ({dataset:{act}})}});
  const fill = obj => Object.entries(obj).forEach(([k,v]) => find('#'+k).value=v);
  const historicalTest=process.argv.includes('--live-historical-paper');
  if (process.argv.includes('--live-auth') || process.argv.includes('--live-risk') || historicalTest) {
    const riskTest=process.argv.includes('--live-risk');
    await click('nav14');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/PAPER ONLY \/ UNVALIDATED STRATEGY/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    assert.match(find('#dhanAuthStatus').textContent,/Configured.*Client \*{8}/);
    fill({lpId:'586795',lpExpiry:'2026-12-23',lpStrike:'375',lpSide:'CE',lpTransport:'websocket',
      lpStrategy:'close-breakout-v1',lpWindow:'2',lpOpeningStart:'',lpStart:'09:00',lpEnd:'09:08',lpCutoff:'09:06',lpFee:'0.10',
      lpSlippage:'0.05',lpLimit:'20',lpAge:'90',lpObservation:'5'});
    assert.equal(find('#lpStopUnit').value,'off');
    assert.equal(find('#lpTargetUnit').value,'off');
    if(historicalTest){
      assert.match(find('#screen').innerHTML,/Experimental historical signals \+ WebSocket paper execution/);
      fill({lpCandleSource:'dhan_historical_paper'});
      find('#lpExperimentalConfirmed').checked=true;
    }else assert.doesNotMatch(find('#screen').innerHTML,/dhan_historical_paper/);
    if(riskTest)fill({lpStopUnit:'points',lpStopValue:'0.15',lpTargetUnit:'percent',lpTargetValue:'15'});
    find('#lpConfirmed').checked=true;
    await click('liveStart');
    const start=researchRequests.find(({path})=>path==='/api/research-live-paper-start');
    assert.equal(start.body.confirmed,true);
    assert.ok(!Object.hasOwn(start.body,'token')&&!Object.hasOwn(start.body,'client_id'));
    assert.match(find('#lpDetail').innerHTML,/PAPER ONLY \/ UNVALIDATED STRATEGY/);
    if(historicalTest){
      assert.equal(start.body.experimental_confirmed,true);
      assert.equal(start.body.candle_source,'dhan_historical_paper');
      assert.equal(start.body.transport,'websocket');
      assert.match(find('#lpDetail').innerHTML,/Experimental historical entry deadline/);
    }else assert.ok(!Object.hasOwn(start.body,'experimental_confirmed'));
    if(riskTest){
      assert.deepEqual(start.body.intrabar_risk,{
        stop_loss:{unit:'points',value:'0.15'},take_profit:{unit:'percent',value:'15'}
      });
      assert.match(find('#lpDetail').innerHTML,/Intrabar sampled trade grid v1/);
      assert.match(find('#lpDetail').innerHTML,/Tick size ₹0.05/);
      assert.match(find('#lpDetail').innerHTML,/0.15 points/);
    }else assert.ok(!Object.hasOwn(start.body,'intrabar_risk'));
    await click('liveStop');
    assert.match(find('#message').textContent,/Paper feed stopped/);
    if(historicalTest){
      const box={};
      const blank=()=>'';
      const signal={candle_available_at:'09:03:02.100',decided_at:'09:03:02.300',
        entry_deadline:'09:03:05.000',historical_response_id:4};
      const run={id:1,events:[],plan:{history_mode:'experimental_paper',strategy:{},settings:{},risk:{},policy:{}},
        state:{active:true,trades:[],pending:{signal,deadline:signal.entry_deadline},intrabar:{status:'waiting'},
          history:{signal_commit:{response_id:4,observed_at:'09:03:02.500'}}}};
      const renderer=vm.createContext({page:14,live:{current:run},document:{querySelector:()=>box},
        esc:x=>String(x??''),dhanLabel:blank,card:x=>x,table:blank,btn:blank,
        validationParams:blank,validationCosts:blank});
      const labels=script.slice(script.indexOf('const liveRiskName='),script.indexOf('function syncLiveRisk(){'));
      vm.runInContext(labels+script.slice(script.indexOf('function showLive(){'),script.indexOf('function haltLivePoll(){')),renderer);
      vm.runInContext('showLive()',renderer);
      assert.match(box.innerHTML,/Signal inputs available 09:03:02\.100 .* Decision 09:03:02\.300 .* Commit return 09:03:02\.500 .* Entry deadline 09:03:05\.000/);
      return;
    }
    if(riskTest){
      const box={};
      const run={id:1,events:[],plan:{intrabar_risk:{tick:{},...start.body.intrabar_risk},
        strategy:{},settings:{},risk:{},policy:{}}};
      const blank=()=>'';
      const renderer=vm.createContext({page:14,live:{current:run},document:{querySelector:()=>box},
        esc:x=>String(x??''),dhanLabel:blank,card:x=>x,table:blank,btn:blank,
        validationParams:blank,validationCosts:blank});
      const labels=script.slice(script.indexOf('const liveRiskName='),script.indexOf('function syncLiveRisk(){'));
      vm.runInContext(labels+script.slice(script.indexOf('function showLive(){'),script.indexOf('function haltLivePoll(){')),renderer);
      for(const [status,label] of [['monitoring','Monitoring'],['suspended','Suspended'],['recovering','Recovering'],
                                    ['unresolved','Unresolved'],['closed','Closed']]){
        run.state={active:!['closed','unresolved'].includes(status),trades:[],
          position:status==='closed'?null:{entry:{},intrabar:{}},
          intrabar:{status,unresolved_reason:status==='unresolved'?'Fixture unresolved':null}};
        vm.runInContext('showLive()',renderer);
        assert.match(box.innerHTML,new RegExp('Status '+label));
        if(status==='suspended'||status==='recovering')assert.doesNotMatch(box.innerHTML,/Monitoring/);
      }
      return;
    }
    fill({lpCandleSource:'dhan_historical',lpObservation:'20'});
    find('#lpConfirmed').checked=true;
    await click('liveStart');
    assert.match(find('#lpDetail').innerHTML,/Dhan historical 1-minute \(shadow only\)/);
    assert.match(find('#lpDetail').innerHTML,/Observation window 20 seconds/);
    assert.match(find('#lpDetail').innerHTML,/Historical shadow signal deadline <strong>5 seconds after candle close/);
    await click('liveStop');
    assert.match(find('#message').textContent,/Paper feed stopped/);
    return;
  }
  if (process.argv.includes('--library')) {
    const {filters,settings,sessions,reportHash} = JSON.parse(process.argv[process.argv.indexOf('--library')+1]);
    await click('nav1');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Expired archive unavailable/);
    assert.match(find('#screen').innerHTML,/Volume unit unverified/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    assert.match(find('#librarySessions').innerHTML,/Unchecked/);
    fill({libraryExpiry:'',libraryStrike:'',librarySide:'',libraryId:filters.security_id.slice(0,-1)});
    await click('libraryFilter');
    assert.match(find('#librarySessions').textContent,/No saved sessions match/);
    fill({libraryExpiry:filters.expiry,libraryStrike:filters.strike,librarySide:filters.side,libraryId:filters.security_id,
      libraryLookback:String(settings.lookback),libraryCutoff:settings.cutoff,libraryFee:settings.round_trip_fee,
      librarySlippage:settings.slippage_per_fill});
    await click('libraryCheck');
    const rows = [...find('#librarySessions').innerHTML.matchAll(/<tr>([\s\S]*?)<\/tr>/g)]
      .map(match => match[1]).filter(row => row?.includes('libraryChart'));
    assert.equal(rows.length,sessions.length);
    for (const session of sessions) {
      const row = rows.find(row => row.includes(`libraryChart${session.id}"`));
      for (const label of [filters.expiry, `${filters.strike} ${filters.side}`, `ID ${filters.security_id}`,
                          session.date, 'Dhan · 1-minute', ...[session.count,session.first,session.last].map(v => `<td>${v}</td>`),
                          session.gaps ? `${session.gaps} minute starts` : '<td>0</td>', 'Unverified',
                          session.eligible ? `Eligible at ${settings.cutoff} IST` : 'Ineligible · Gap']) {
        assert.ok(row?.includes(label), `Missing ${label} in ${session.date} coverage row`);
      }
    }
    assert.deepEqual(dhanRequests,[]);
    for (const session of sessions) {
      await click('libraryChart'+session.id);
      assert.match(find('#message').textContent,/Opened the saved Dhan snapshot/);
      assert.ok(find('#dhanTitle').textContent.includes(session.date));
      assert.ok(find('#chartHelp').textContent.includes(`${session.count} candles · Dhan · 1-minute`));
      assert.deepEqual(dhanRequests.at(-1),{path:'/api/dhan-chart',body:{id:session.id}});
      await click('nav1');
      await Promise.all(requests);
      await settle();
    }
    handlers.input({target:{id:'libraryCutoff',value:'00:00'}});
    assert.doesNotMatch(find('#librarySessions').innerHTML,/Eligible at/);
    assert.match(find('#librarySessions').innerHTML,/Unchecked/);
    assert.ok(dhanRequests.every(({path}) => ['/api/dhan-coverage','/api/dhan-chart'].includes(path)));
    if (reportHash) {
      await click('nav9');
      await Promise.all(requests);
      await settle();
      fill({researchSaved:'1'});
      await click('researchOpen');
      assert.match(find('#message').textContent,/Input hash and ledger match/);
      assert.ok(find('#researchReport').innerHTML.includes(reportHash));
    }
    console.log('Data Library UI smoke passed: exact filters, observed coverage, eligibility, offline charts and stale-check clearing.');
    return;
  }
  await click('nav1');
  fill({start:'2026-11-01',end:'2026-11-30',kind:'Both'});
  await click('load');
  assert.match(find('#message').textContent,/756 added/);
  await click('nav2');
  fill({symbol:'NOV FUT',start:'2026-11-04',end:'2026-11-04'});
  await click('chart');
  assert.match(find('#chartHelp').textContent,/12 candles/);
  assert.equal(paints.length, 12);
  await click('nav3');
  fill({symbol:'NOV FUT',start:'2026-11-01',end:'2026-11-30',lookback:'3',fee:'0.10'});
  await click('run');
  assert.match(find('#screen').innerHTML,/Saved Backtest Runs/);
  await click('nav5');
  fill({run:'1'});
  await click('replay');
  assert.match(find('#message').textContent,/0 broker orders/);
  await click('nav7');
  await Promise.all(requests);
  await settle();
  assert.match(find('#screen').innerHTML,/MCX Daily CSV/);
  console.log('UI smoke passed: startup, tabs, demo import, chart, saved run, replay, daily tab.');
  if (process.argv.includes('--dhan')) {
    await click('nav8');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML, /Dhan 1-Minute/);
    assert.doesNotMatch(find('#screen').innerHTML, /type="password"/);
    assert.match(find('#dhanAuthStatus').textContent,/Configured.*Client \*{8}/);
    assert.deepEqual(statusRequests,[{path:'/api/dhan-status',body:{}}]);
    assert.deepEqual(dhanRequests, [{path:'/api/dhan-coverage',body:{}}]);
    await click('dhanContracts');
    assert.match(find('#dhanContract').innerHTML, /2027-01-21.*380 PE.*601234/);
    fill({dhanContract:'601234',dhanDate:'2026-12-15'});
    await click('dhanLoad');
    assert.match(find('#message').textContent,/completed IST date/);
    fill({dhanDate:'2026-12-14'});
    const before = paints.length;
    await click('dhanLoad');
    assert.match(find('#message').textContent,/Saved the candles returned by Dhan/);
    assert.match(find('#dhanTitle').textContent,/NATGASMINI.*380 PE.*601234.*2026-12-14/);
    assert.match(find('#chartHelp').textContent,/2 candles.*Dhan · 1-minute/);
    assert.match(find('#dhanSummary').innerHTML,/1 absent minute start/);
    assert.match(find('#dhanSummary').innerHTML,/Volume unit unverified/);
    assert.match(find('#dhanSummary').innerHTML,/10\.0000000000000000000000000001/);
    await Promise.all(requests);
    await settle();
    assert.match(find('#dhanAuthStatus').textContent,/Market-data authentication verified.*Client \*{8}/);
    assert.equal(paints.length-before,2);
    assert.ok(paints[before+1][0]-paints[before][0]>400);
    await click('dhanLoad');
    assert.match(find('#message').textContent,/Opened the saved Dhan snapshot/);
    assert.equal(Object.hasOwn(dhanRequests.at(-1).body,'token'),false);
    await click('nav2');
    fill({symbol:'NOV FUT',start:'2026-11-04',end:'2026-11-04'});
    await click('chart');
    assert.match(find('#chartHelp').textContent,/12 candles/);
    await click('nav8');
    await Promise.all(requests);
    await settle();
    await click('dhanView');
    assert.match(find('#message').textContent,/Opened the saved Dhan snapshot/);
    assert.deepEqual(dhanRequests.at(-1),{path:'/api/dhan-chart',body:{id:1}});
    console.log('Dhan UI smoke passed: masked backend status, exact contract selection, timed candle gap, cached load and offline view.');
  }
  if (process.argv.includes('--range')) {
    await click('nav8');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Saved Session Coverage/);
    assert.match(find('#dhanCoverage').innerHTML,/2026-12-11.*09:00.*09:05.*Open Chart/);
    assert.equal(find('#dhanRangeEnd').max,'2026-12-14');
    await click('dhanContracts');
    fill({dhanContract:'601234',dhanRangeStart:'2026-12-10',dhanRangeEnd:'2026-12-14'});
    find('#dhanRangeDiagnostics').checked=true;
    await click('dhanRange');
    assert.match(find('#dhanRangeProgress').innerHTML,/5 of 5 dates processed/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-10<\/td><td>Saved/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-11<\/td><td>Already saved/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-12<\/td><td>No bars returned/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-13<\/td><td>Incomplete \/ validation failed/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-14<\/td><td>Request failed/);
    assert.match(find('#dhanRangeProgress').innerHTML,/fromDate 2026-12-12 00:00:00 · toDate 2026-12-12 23:59:59/);
    assert.doesNotMatch(find('#dhanRangeProgress').innerHTML,/fromDate 2026-12-11|mock-dhan-test-token/);
    assert.match(find('#dhanRangeProgress').innerHTML,/Retry Unresolved Dates/);
    await click('nav1');
    const outcomes=find('#libraryDhanOutcomes').innerHTML;
    assert.match(outcomes,/2026-12-10<\/td><td>Saved/);
    assert.match(outcomes,/2026-12-11<\/td><td>Already saved/);
    assert.match(outcomes,/2026-12-12<\/td><td>Unavailable<\/td><td>Dhan returned no bars/);
    assert.match(outcomes,/2026-12-13<\/td><td>Rejected/);
    assert.match(outcomes,/2026-12-14<\/td><td>Unavailable \(request failed\)/);
    assert.doesNotMatch(outcomes,/holiday|mock-dhan-test-token/i);
    assert.match(outcomes,/Open Dhan Loader to Retry/);
    await click('nav8');
    await click('dhanRetry');
    const calls=dhanRequests.filter(r=>r.path==='/api/dhan-range');
    assert.equal(calls.length,2);
    assert.deepEqual(calls[1].body.dates,['2026-12-12','2026-12-13','2026-12-14']);
    assert.equal(calls[1].body.security_id,'601234');
    assert.equal(calls[1].body.diagnostics,true);
    assert.ok(calls.every(({body})=>!Object.hasOwn(body,'token')));
    assert.match(find('#dhanCoverage').innerHTML,/2026-12-12.*22:58.*23:00.*1 minute starts/);
    assert.match(find('#dhanRangeProgress').innerHTML,/2026-12-12<\/td><td>Saved/);
    assert.match(find('#dhanRangeProgress').innerHTML,/Returned IST dates 2026-12-12 \(2\).*First 2026-12-12T22:58:00\+05:30/);
    assert.doesNotMatch(find('#dhanRangeProgress').innerHTML,/Retry Unresolved Dates/);
    await click('dhanCoverageView1');
    assert.deepEqual(dhanRequests.at(-1),{path:'/api/dhan-chart',body:{id:1}});
    assert.match(find('#chartHelp').textContent,/6 candles.*Dhan · 1-minute/);
    console.log('Range UI smoke passed: per-date results, retry, coverage and tokenless chart reopening.');
  }
  if (process.argv.includes('--research')) {
    await click('nav9');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Research Backtest/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    assert.match(find('#researchSource').innerHTML,/2026-12-11.*NATGASMINI.*390 PE.*700001/);
    fill({researchSource:'1'});
    handlers.input({target:{id:'researchSource',value:'1'}});
    assert.equal(find('#researchCutoff').value,'09:05');
    assert.match(find('#researchCoverage').textContent,/6 stored candles.*09:00–09:05/);
    fill({researchLookback:'2',researchFee:'',researchSlippage:'0.20'});
    await click('researchRun');
    assert.match(find('#message').textContent,/Enter both costs explicitly/);
    fill({researchFee:'0.30'});
    await click('researchRun');
    assert.match(find('#message').textContent,/Saved research report #1/);
    assert.match(find('#researchReport').innerHTML,/Input SHA-256.*[0-9a-f]{64}/);
    assert.match(find('#researchReport').innerHTML,/Modeled fills.*without bid\/ask/);
    assert.match(find('#researchReport').innerHTML,/₹1\.3/);
    assert.deepEqual(researchRequests.at(-1),{path:'/api/research-run',body:{session_id:1,lookback:2,
      cutoff:'09:05',round_trip_fee:'0.30',slippage_per_fill:'0.20'}});
    await click('nav4');
    assert.match(find('#screen').innerHTML,/Saved Backtest Runs/);
    assert.doesNotMatch(find('#screen').innerHTML,/Research report/);
    await click('nav9');
    await Promise.all(requests);
    await settle();
    fill({researchSaved:'1'});
    await click('researchOpen');
    assert.deepEqual(researchRequests.at(-1),{path:'/api/research-report',body:{id:1}});
    assert.match(find('#message').textContent,/Input hash and ledger match/);
    assert.deepEqual(dhanRequests,[]);
    console.log('Research UI smoke passed: saved selection, coverage, explicit costs, modeled ledger, separate reports and offline reopen.');
  }
  if (process.argv.includes('--multi')) {
    await click('nav10');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Multi-session Research/);
    assert.match(find('#multiContract').innerHTML,/NATGASMINI.*390 PE.*700001/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    fill({multiContract:'700001|2026-12-23|390|PE',multiStart:'2026-12-10',multiEnd:'2026-12-12',
      multiLookback:'2',multiCutoff:'09:05',multiFee:'0.30',multiSlippage:'0.20'});
    await click('multiRun');
    assert.match(find('#message').textContent,/Saved combined report #1/);
    const report=find('#multiReport').innerHTML;
    assert.match(report,/Max drawdown/);
    assert.match(report,/2026-12-11<\/td><td>Skipped.*No saved snapshot/);
    assert.match(report,/2026-12-12<\/td><td>Zero trades/);
    assert.match(report,/Modeled trade ledger/);
    assert.match(report,/Snapshot hashes/);
    assert.deepEqual(researchRequests.at(-1),{path:'/api/research-multi-run',body:{security_id:'700001',expiry:'2026-12-23',
      strike:'390',side:'PE',start:'2026-12-10',end:'2026-12-12',lookback:2,cutoff:'09:05',round_trip_fee:'0.30',slippage_per_fill:'0.20'}});
    await click('nav9');
    await Promise.all(requests);
    await settle();
    assert.match(find('#researchSaved').innerHTML,/No research reports saved/);
    await click('nav10');
    await Promise.all(requests);
    await settle();
    fill({multiSaved:'1'});
    await click('multiOpen');
    assert.match(find('#message').textContent,/Input hashes and ledger match/);
    assert.deepEqual(dhanRequests,[]);
    console.log('Multi-session UI smoke passed: exact contract, shared settings, skip and zero-trade labels, separate reports and reopen.');
  }
  if (process.argv.includes('--compare')) {
    await click('nav11');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Strategy Lab &amp; Compare/);
    assert.match(find('#compareContract').innerHTML,/NATGASMINI.*390 PE.*700001/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    fill({compareContract:'700001|2026-12-23|390|PE',compareStart:'2026-12-10',compareEnd:'2026-12-12',compareCutoff:'09:06',
      compareFee:'0.30',compareSlippage:'0.20',compareLookback:'2',compareOpeningWindow:'2',compareOpeningStart:'09:00',compareReboundLookback:'2'});
    for (const id of ['close-breakout-v1','opening-range-v1','rolling-rebound-v1'])find('#use-'+id).checked=true;
    await click('compareRun');
    assert.match(find('#message').textContent,/Saved comparison #1/);
    const report=find('#compareReport').innerHTML;
    assert.match(report,/Common eligible dates 2.*Excluded dates 1/);
    assert.match(report,/2026-12-12.*Opening-range breakout v1.*start candle is unavailable/);
    assert.match(report,/2026-12-11<\/td><td>Zero trades/);
    assert.match(report,/Max drawdown/);
    assert.match(report,/Modeled trade ledger/);
    assert.match(report,/Comparison SHA-256/);
    assert.deepEqual(researchRequests.at(-1),{path:'/api/research-compare-run',body:{security_id:'700001',expiry:'2026-12-23',
      strike:'390',side:'PE',start:'2026-12-10',end:'2026-12-12',cutoff:'09:06',round_trip_fee:'0.30',slippage_per_fill:'0.20',
      strategies:[{id:'close-breakout-v1',parameters:{lookback:2}},
        {id:'opening-range-v1',parameters:{window:2,session_start:'09:00'}},{id:'rolling-rebound-v1',parameters:{lookback:2}}]}});
    await click('nav3');
    assert.match(find('#screen').innerHTML,/Demo Strategy Lab/);
    await click('nav11');
    await Promise.all(requests);
    await settle();
    fill({compareSaved:'1'});
    await click('compareOpen');
    assert.deepEqual(researchRequests.at(-1),{path:'/api/research-compare-report',body:{id:1}});
    assert.match(find('#message').textContent,/Input hashes and ledgers match/);
    assert.equal(find('#compareReport').innerHTML,report);
    assert.deepEqual(dhanRequests,[]);
    console.log('Strategy comparison UI smoke passed: configured versions, common dates, exclusions, distinct zero-trade days and offline reopen.');
  }
  if (process.argv.includes('--validation')) {
    await click('nav12');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Research Validation/);
    assert.match(find('#rvContract').innerHTML,/NATGASMINI.*390 PE.*700001/);
    assert.doesNotMatch(find('#screen').innerHTML,/type="password"/);
    fill({rvContract:'700001|2026-12-23|390|PE',rvStrategy:'close-breakout-v1',rvWindow:'2',rvOpeningStart:'',
      rvDevStart:'2026-12-01',rvDevEnd:'2026-12-01',rvDevDays:'1',rvDevTrades:'1',rvHoldStart:'2026-12-03',
      rvHoldEnd:'2026-12-05',rvHoldDays:'2',rvHoldTrades:'1',rvCutoff:'09:06',rvFee:'0.30',rvSlippage:'0.20',
      rvStressFee:'0.60',rvStressSlippage:'0.20',rvBaseNet:'0',rvStressNet:'0',rvDrawdown:'10',rvStreak:'3',rvMode:'fresh',rvSeen:''});
    find('#rvAttested').checked=true;
    await click('validationPreview');
    assert.match(find('#rvPreview').innerHTML,/Development preview/);
    assert.doesNotMatch(find('#rvPreview').innerHTML,/2026-12-03/);
    assert.equal(researchRequests.at(-1).path,'/api/research-validation-preview');
    assert.ok(!Object.hasOwn(researchRequests.at(-1).body,'holdout'));
    await click('validationFreeze');
    assert.match(find('#rvPlan').innerHTML,/Frozen plan #1.*Plan SHA-256.*Evaluate Frozen Holdout/);
    assert.equal(find('#rvReport').innerHTML,'');
    assert.ok(!researchRequests.some(r=>r.path==='/api/research-validation-evaluate'));
    await click('validationEvaluate');
    const report=find('#rvReport').innerHTML;
    assert.match(report,/PASS · Fresh holdout/);
    assert.match(report,/2026-12-04<\/td><td>Zero trades/);
    assert.match(report,/2026-12-05.*No saved snapshot/);
    assert.match(report,/Modeled research evidence only/);
    assert.match(report,/Holdout input SHA-256/);
    assert.deepEqual(researchRequests.find(r=>r.path==='/api/research-validation-evaluate').body,{id:1});
    await click('nav0');
    await click('nav12');
    await Promise.all(requests);
    await settle();
    fill({rvSaved:'1'});
    await click('validationOpen');
    assert.equal(find('#rvReport').innerHTML,'');
    await click('validationReport');
    assert.deepEqual(researchRequests.findLast(r=>r.path==='/api/research-validation-report').body,{id:1});
    assert.match(find('#message').textContent,/Input hashes, ledger and verdict match/);
    assert.equal(find('#rvReport').innerHTML,report);
    assert.deepEqual(dhanRequests,[]);
    console.log('Validation UI smoke passed: separate development preview, freeze, evaluation and verified report reopen.');
  }
  if (process.argv.includes('--paper')) {
    await click('nav13');
    await Promise.all(requests);
    await settle();
    assert.match(find('#screen').innerHTML,/Offline Paper Replay.*INSUFFICIENT DATA/);
    assert.match(find('#prSession').innerHTML,/2026-12-10.*390 PE.*700001/);
    fill({prSession:'1',prStrategy:'close-breakout-v1',prWindow:'2',prOpeningStart:'',prCutoff:'09:06',
      prFee:'0.30',prSlippage:'0.20',prLimit:'20',prPace:'350'});
    await click('paperStart');
    assert.match(find('#prControl').innerHTML,/Cursor 0 \/ 13/);
    await click('paperResume');
    await click('paperPause');
    assert.match(find('#prControl').innerHTML,/paused.*Cursor 0 \/ 13/);
    await click('paperStep');
    assert.match(find('#prDetail').innerHTML,/Only the open price is available/);
    assert.doesNotMatch(find('#prDetail').innerHTML,/Completed OHLC/);
    for (let i=0;i<5;i++)await click('paperStep');
    assert.match(find('#prDetail').innerHTML,/Pending simulated entry.*09:03:00/);
    assert.doesNotMatch(find('#prDetail').innerHTML,/Simulated long/);
    await click('paperStep');
    assert.match(find('#prDetail').innerHTML,/Simulated long.*Modeled buy 14.2/);
    await click('paperStop');
    assert.match(find('#prDetail').innerHTML,/Unresolved long.*no exit modeled/);
    assert.doesNotMatch(find('#prControl').innerHTML,/Step One Event/);
    fill({prSaved:'1'});
    await click('paperOpen');
    assert.match(find('#message').textContent,/Reopened and verified/);
    assert.match(find('#prDetail').innerHTML,/Frozen inputs, event history, cursor, position and ledger verified/);
    assert.deepEqual(dhanRequests,[]);
    console.log('Offline paper UI smoke passed: freeze, resume, pause, chronological step, unresolved stop and offline verification.');
  }
}
main().catch(e => { console.error(e); process.exitCode = 1; });
