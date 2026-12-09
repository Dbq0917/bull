'use strict';

const assert = require('assert');
const {
  ExportPager,
  MemoryExportStore,
  RowTooLargeError,
  PageOutOfRangeError,
  MB
} = require('../lib/export');

describe('ExportPager (in-memory store)', () => {
  let store;
  let pager;
  const NAME = 'ledger';

  beforeEach(() => {
    store = new MemoryExportStore();
    pager = new ExportPager(store, { pageSize: 5000, fetchChunkSize: 500 });
  });

  function makeEntries(amount) {
    const entries = [];
    for (let i = 0; i < amount; i++) {
      entries.push({ seq: i, note: `row-${i}` });
    }
    return entries;
  }

  describe('snapshot and counts', () => {
    it('handles an empty ledger without issuing range reads', async () => {
      const snapshot = await pager.openSnapshot(NAME);
      assert.strictEqual(snapshot.total, 0);
      assert.strictEqual(snapshot.pageCount, 0);
      await assert.rejects(
        () => pager.streamPage(snapshot, 0, async () => {}),
        PageOutOfRangeError
      );
      const metrics = await pager.exportAll(snapshot, async () => {
        throw new Error('empty export must not emit batches');
      });
      assert.strictEqual(metrics.emittedRows, 0);
      assert.strictEqual(metrics.trips, 0);
      assert.strictEqual(metrics.countsAgree, true);
    });

    it('reports page count from the stable slot total', async () => {
      await store.append(NAME, makeEntries(5000));
      const snapshot = await pager.openSnapshot(NAME);
      assert.strictEqual(snapshot.total, 5000);
      assert.strictEqual(snapshot.pageCount, 1);
    });

    it('keeps the total unchanged after mid-stream deletes', async () => {
      await store.append(NAME, makeEntries(5000));
      const before = await pager.openSnapshot(NAME);
      await store.markDeleted(NAME, 'E100');
      await store.markDeleted(NAME, 'E2500');
      const after = await pager.openSnapshot(NAME);
      assert.strictEqual(after.total, before.total);
      assert.strictEqual(await store.countTotal(NAME), 5000);
    });
  });

  describe('readPage ordering and blanks', () => {
    it('emits exactly one row per slot even when rows are deleted', async () => {
      await store.append(NAME, makeEntries(5000));
      const deletedIds = ['E100', 'E2500', 'E4999'];
      for (const id of deletedIds) {
        await store.markDeleted(NAME, id);
      }

      const snapshot = await pager.openSnapshot(NAME);
      const rows = await pager.readPage(snapshot, 0);

      assert.strictEqual(rows.length, 5000);
      assert.strictEqual(rows.filter(row => row.deleted).length, 3);
      // No forward shifting: each blank keeps its original index.
      rows.forEach((row, position) => {
        assert.strictEqual(row.index, position);
      });
      assert.deepStrictEqual(
        rows.filter(row => row.deleted).map(row => row.index),
        [100, 2500, 4999]
      );
      assert.strictEqual(rows[101].data.seq, 101);
    });

    it('treats a missing payload as an in-place blank, not a shift', async () => {
      await store.append(NAME, makeEntries(10));
      store.data.get(NAME).delete('E4');
      const snapshot = await pager.openSnapshot(NAME);
      const rows = await pager.readPage(snapshot, 0);
      assert.strictEqual(rows.length, 10);
      assert.strictEqual(rows[4].deleted, true);
      assert.strictEqual(rows[5].index, 5);
    });

    it('rejects pages outside the snapshot', async () => {
      await store.append(NAME, makeEntries(5000));
      const snapshot = await pager.openSnapshot(NAME);
      await assert.rejects(() => pager.readPage(snapshot, 1), PageOutOfRangeError);
      await assert.rejects(() => pager.readPage(snapshot, -1), PageOutOfRangeError);
    });
  });

  describe('round-trip efficiency', () => {
    it('uses chunked bulk reads instead of one request per record', async () => {
      await store.append(NAME, makeEntries(5000));
      const snapshot = await pager.openSnapshot(NAME);
      const baseline = store.roundTrips;
      const metrics = await pager.streamPage(snapshot, 0, async () => {});
      const pageTrips = store.roundTrips - baseline;

      // 1 index read + ceil(5000/500) chunks = 11, never 5000.
      assert.strictEqual(metrics.roundTrips, 11);
      assert.strictEqual(pageTrips, 11);
      assert.ok(pageTrips < 5000);
    });
  });

  describe('memory bound', () => {
    it('flushes batches to keep peak buffered bytes inside the budget', async () => {
      // Small 200 KB budget so a 5000-row page must split into trips.
      const tightPager = new ExportPager(store, {
        pageSize: 5000,
        fetchChunkSize: 500,
        memoryBudgetBytes: 200 * 1024
      });
      await store.append(NAME, makeEntries(5000));
      const snapshot = await tightPager.openSnapshot(NAME);

      let batches = 0;
      let totalRows = 0;
      const metrics = await tightPager.streamPage(snapshot, 0, async batch => {
        batches++;
        totalRows += batch.length;
      });

      assert.ok(batches > 1, 'expected the page to be split into trips');
      assert.strictEqual(totalRows, 5000);
      assert.ok(
        metrics.peakBufferedBytes <= tightPager.hardBudgetBytes,
        `peak ${metrics.peakBufferedBytes} exceeds hard cap ${tightPager.hardBudgetBytes}`
      );
    });

    it('holds under the default 50 MB ceiling for a 5000-row page', async () => {
      await store.append(NAME, makeEntries(5000));
      const snapshot = await pager.openSnapshot(NAME);
      const metrics = await pager.streamPage(snapshot, 0, async () => {});
      assert.ok(metrics.peakBufferedBytes <= 50 * MB);
    });

    it('throws RowTooLargeError when one row cannot fit the hard budget', async () => {
      const tinyPager = new ExportPager(store, {
        pageSize: 10,
        memoryBudgetBytes: 64,
        memoryToleranceRatio: 0.1
      });
      await store.append(NAME, [{ payload: 'x'.repeat(200) }]);
      const snapshot = await tinyPager.openSnapshot(NAME);
      await assert.rejects(
        () => tinyPager.streamPage(snapshot, 0, async () => {}),
        RowTooLargeError
      );
    });
  });

  describe('exportAll reassembly and the three-number invariant', () => {
    it('re-sequences every trip into global order and agrees on counts', async () => {
      const tightPager = new ExportPager(store, {
        pageSize: 2000,
        fetchChunkSize: 500,
        memoryBudgetBytes: 100 * 1024
      });
      await store.append(NAME, makeEntries(5000));
      await store.markDeleted(NAME, 'E7');
      await store.markDeleted(NAME, 'E3333');

      const snapshot = await tightPager.openSnapshot(NAME);
      const collected = [];
      const metrics = await tightPager.exportAll(snapshot, async batch => {
        for (const row of batch) {
          collected.push(row);
        }
      });

      assert.strictEqual(metrics.pages, 3);
      assert.strictEqual(metrics.emittedRows, 5000);
      assert.strictEqual(collected.length, 5000);
      collected.forEach((row, position) => {
        assert.strictEqual(row.index, position);
      });
      assert.deepStrictEqual(
        collected.filter(row => row.deleted).map(row => row.index),
        [7, 3333]
      );
      assert.strictEqual(metrics.countsAgree, true);
    });
  });
});
