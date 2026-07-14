const label = process.env.LABEL || 'CLUSTER';
try {
  const s = db.getSiblingDB('admin').runCommand({ serverStatus: 1 });
  print(label + ' host=' + s.host + ' process=' + s.process);
  if (s.connections) print(label + ' connections current=' + s.connections.current + ' available=' + s.connections.available);
  if (s.opcounters) print(label + ' opcounters=' + JSON.stringify(s.opcounters));
  if (s.wiredTiger && s.wiredTiger.cache) {
    const wt = s.wiredTiger.cache;
    print(label + ' wt cache bytes read into=' + wt['bytes read into cache'] + ' bytes written from=' + wt['bytes written from cache'] + ' pages evicted=' + wt['pages evicted by application threads']);
  }
  if (s.metrics && s.metrics.document) print(label + ' metrics.document=' + JSON.stringify(s.metrics.document));
} catch (e) { print(label + ' serverStatus err=' + e); }

// Measure a single upsert wall time — real bulk write mimicking the applier
const key = 'lat-probe-' + Math.random().toString(36).slice(2, 10);
const rdb = db.getSiblingDB('risprod');
const promotions = rdb['stg.promotions'];
try {
  const t0 = Date.now();
  const bulk = promotions.initializeUnorderedBulkOp();
  for (let i = 0; i < 8; i++) {
    const k = key + '-' + i;
    bulk.find({ _id: k, $or: [ { '__dwp__.optime': { $lt: Timestamp(0,0) } }, { '__dwp__.optime': { $exists: false } } ] })
        .upsert()
        .updateOne({ $set: { store_id: i, '__dwp__.optime': Timestamp(Math.floor(Date.now()/1000), 1), '__dwp__.source': 'lat-probe' } });
  }
  const res = bulk.execute();
  const dt = Date.now() - t0;
  print(label + ' bulk 8x upsert wallMs=' + dt + ' res=' + JSON.stringify({ins:res.nInserted, upserted:res.nUpserted, modified:res.nModified, matched:res.nMatched}));
  // Cleanup probe rows
  promotions.deleteMany({ _id: { $regex: '^lat-probe-' } });
} catch (e) { print(label + ' bulk probe err=' + e); }
