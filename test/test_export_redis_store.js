'use strict';

const assert = require('assert');
const IORedis = require('ioredis');
const {
  ExportPager,
  RedisExportStore,
  MB
} = require('../lib/export');

describe('ExportPager against real Redis', function() {
  this.timeout(20000);

  let client;
  let store;
  let pager;
  const NAME = 'redis-ledger';

  before(async () => {
    client = new IORedis({ host: '127.0.0.1', port: 6379 });
    store = new RedisExportStore(client);
    pager = new ExportPager(store, { pageSize: 5000, fetchChunkSize: 500 });
    await client.ping();
  });

  beforeEach(async () => {
    await client.del(
      `${store.prefix}:${NAME}:index`,
      `${store.prefix}:${NAME}:data`
    );
  });

  after(async () => {
    await client.quit();
  });

  function makeEntries(amount) {
    const entries = [];
    for (let i = 0; i < amount; i++) {
      entries.push({ seq: i, note: `row-${i}` });
    }
    return entries;
  }

  it('keeps index, emitted rows and reported total identical after deletes', async () => {
    await store.append(NAME, makeEntries(5000));
    const index = await client.lrange(`${store.prefix}:${NAME}:index`, 0, -1);
    await store.markDeleted(NAME, index[30]);

    const snapshot = await pager.openSnapshot(NAME);
    assert.strictEqual(snapshot.total, 5000);

    const rows = await pager.readPage(snapshot, 0);
    assert.strictEqual(rows.length, 5000);
    assert.strictEqual(rows[30].deleted, true);
    assert.strictEqual(rows[31].index, 31);
    assert.strictEqual(await store.countTotal(NAME), 5000);
  });

  it('fetches a 5000-row page in a handful of round trips under the latency budget', async () => {
    await store.append(NAME, makeEntries(5000));
    const snapshot = await pager.openSnapshot(NAME);

    const metrics = await pager.streamPage(snapshot, 0, async () => {});
    assert.strictEqual(metrics.emittedRows, 5000);
    assert.strictEqual(metrics.roundTrips, 11);
    assert.ok(metrics.peakBufferedBytes <= 50 * MB);
    // Soft assertion: local Redis should be well inside the 100/120 ms goal.
    assert.ok(
      metrics.latencyMs <= pager.softLatencyMs,
      `page took ${metrics.latencyMs}ms, budget ${pager.softLatencyMs}ms`
    );
  });

  it('streams a multi-page export back in original global order', async () => {
    const multiPager = new ExportPager(store, {
      pageSize: 2000,
      fetchChunkSize: 500,
      memoryBudgetBytes: 100 * 1024
    });
    await store.append(NAME, makeEntries(5000));
    const index = await client.lrange(`${store.prefix}:${NAME}:index`, 0, -1);
    await store.markDeleted(NAME, index[4500]);

    const snapshot = await multiPager.openSnapshot(NAME);
    const collected = [];
    const metrics = await multiPager.exportAll(snapshot, async batch => {
      for (const row of batch) {
        collected.push(row);
      }
    });

    assert.strictEqual(metrics.pages, 3);
    assert.strictEqual(collected.length, 5000);
    collected.forEach((row, position) => {
      assert.strictEqual(row.index, position);
    });
    assert.strictEqual(collected[4500].deleted, true);
    assert.strictEqual(metrics.countsAgree, true);
  });
});
