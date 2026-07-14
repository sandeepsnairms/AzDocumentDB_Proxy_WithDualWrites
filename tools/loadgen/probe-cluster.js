const label = process.env.LABEL || 'CLUSTER';
try {
  const b = db.getSiblingDB('admin').runCommand({ buildInfo: 1 });
  print(label + ' version=' + b.version);
} catch (e) { print(label + ' buildInfo err=' + e); }
try {
  const s = db.getSiblingDB('risprod').runCommand({ dbStats: 1 });
  print(label + ' risprod dataSize=' + s.dataSize + ' storageSize=' + s.storageSize + ' indexSize=' + s.indexSize + ' objects=' + s.objects);
} catch (e) { print(label + ' dbStats err=' + e); }
try {
  const explain = db.getSiblingDB('risprod')['stg.promotions'].find({ _id: 'nonexistent-probe' }).explain('executionStats');
  print(label + ' find({_id:X}) plan=' + JSON.stringify(explain.queryPlanner && explain.queryPlanner.winningPlan, null, 0));
  if (explain.executionStats) {
    print(label + ' find({_id:X}) executionStats: totalKeysExamined=' + explain.executionStats.totalKeysExamined + ' totalDocsExamined=' + explain.executionStats.totalDocsExamined + ' executionTimeMillis=' + explain.executionStats.executionTimeMillis);
  }
} catch (e) { print(label + ' explain err=' + e); }
try {
  // Simulate the applier's wrapped filter shape
  const wrapped = { $and: [ { _id: 'nonexistent-probe' }, { $or: [ { __dwp_optime__: { $lt: new Timestamp(0,0) } }, { __dwp_optime__: { $exists: false } } ] }, { $or: [ { __dwp_optime_source__: 'test' }, { __dwp_optime_source__: { $exists: false } } ] } ] };
  const explain2 = db.getSiblingDB('risprod')['stg.promotions'].find(wrapped).explain('executionStats');
  print(label + ' find(wrapped) plan=' + JSON.stringify(explain2.queryPlanner && explain2.queryPlanner.winningPlan, null, 0));
  if (explain2.executionStats) {
    print(label + ' find(wrapped) executionStats: totalKeysExamined=' + explain2.executionStats.totalKeysExamined + ' totalDocsExamined=' + explain2.executionStats.totalDocsExamined + ' executionTimeMillis=' + explain2.executionStats.executionTimeMillis);
  }
} catch (e) { print(label + ' explain wrapped err=' + e); }
