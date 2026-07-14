// One-shot probe: count promotions docs + list indexes on the cluster the
// script is connected to. Prints PRIMARY / SECONDARY marker taken from env.
const label = process.env.LABEL || 'CLUSTER';
const rdb = db.getSiblingDB('risprod');
const c = rdb['stg.promotions'];
print(label + ' docs=' + c.countDocuments({}));
c.getIndexes().forEach(function (i) {
  print('  idx ' + i.name + ' key=' + JSON.stringify(i.key));
});
