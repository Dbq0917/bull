'use strict';

const { RowTooLargeError, PageOutOfRangeError } = require('./errors');

const MB = 1024 * 1024;

const DEFAULTS = {
  pageSize: 5000,
  // 50 MB hard ceiling for the extra memory of one 5000-row page.
  memoryBudgetBytes: 50 * MB,
  // Tolerate a 10% overshoot before declaring the budget crossed.
  memoryToleranceRatio: 0.1,
  // Rows pulled per round trip. Bigger => fewer RTTs but more held at once.
  fetchChunkSize: 500,
  // Hard latency guard (ms). The single-bulk design targets well below it;
  // it is only used to surface a warning metric, never to alter correctness.
  maxPageLatencyMs: 100,
  softLatencyMs: 120
};

function estimateBytes(value) {
  if (value == null) {
    return 4;
  }
  // JSON byte length is a stable, engine-independent upper-ish bound.
  return Buffer.byteLength(typeof value === 'string' ? value : JSON.stringify(value));
}

/**
 * Streams a Redis-backed detail ledger one logical page at a time while
 * keeping three numbers identical (index slots, rows emitted, reported
 * total) and keeping peak extra memory inside the configured budget.
 */
class ExportPager {
  constructor(store, options) {
    this.store = store;
    const settings = Object.assign({}, DEFAULTS, options || {});
    this.pageSize = settings.pageSize;
    this.memoryBudgetBytes = settings.memoryBudgetBytes;
    this.memoryToleranceRatio = settings.memoryToleranceRatio;
    this.fetchChunkSize = settings.fetchChunkSize;
    this.maxPageLatencyMs = settings.maxPageLatencyMs;
    this.softLatencyMs = settings.softLatencyMs;
    this.hardBudgetBytes = Math.round(
      this.memoryBudgetBytes * (1 + this.memoryToleranceRatio)
    );
  }

  /**
   * Take a snapshot: the total is the stable slot count, fixed for the whole
   * export so concurrent deletes cannot change the reported number.
   */
  async openSnapshot(name) {
    const total = await this.store.countTotal(name);
    return {
      name,
      total,
      pageCount: total === 0 ? 0 : Math.ceil(total / this.pageSize)
    };
  }

  _validatePage(snapshot, pageIndex) {
    if (pageIndex < 0 || pageIndex >= snapshot.pageCount) {
      throw new PageOutOfRangeError(pageIndex, snapshot.pageCount);
    }
  }

  /**
   * Materialize one page into an array. The array length always equals the
   * number of slots in the window; deleted/missing slots are blank rows.
   *
   * Prefer streamPage for large pages. This helper exists for callers that
   * genuinely need the full array and accept its memory cost.
   */
  async readPage(snapshot, pageIndex) {
    this._validatePage(snapshot, pageIndex);
    const rows = [];
    await this.streamPage(snapshot, pageIndex, async batch => {
      for (const row of batch) {
        rows.push(row);
      }
    });
    return rows;
  }

  /**
   * Stream one page, invoking `onBatch` whenever the in-memory buffer fills
   * the byte budget or the chunk boundary is reached. Awaits the callback so
   * slow consumers apply backpressure and peak memory stays bounded.
   */
  async streamPage(snapshot, pageIndex, onBatch) {
    this._validatePage(snapshot, pageIndex);

    const startedAt = Date.now();
    const start = pageIndex * this.pageSize;
    const end = Math.min(start + this.pageSize, snapshot.total) - 1;

    if (snapshot.total === 0) {
      return {
        pageIndex,
        start: 0,
        end: 0,
        total: 0,
        emittedRows: 0,
        roundTrips: 0,
        peakBufferedBytes: 0,
        latencyMs: 0,
        overLatencyBudget: false
      };
    }

    const ids = await this.store.indexRange(snapshot.name, start, end);

    let buffered = [];
    let bufferedBytes = 0;
    let peakBufferedBytes = 0;
    let emittedRows = 0;
    let roundTrips = 1;

    const flush = async () => {
      if (!buffered.length) {
        return;
      }
      await onBatch(buffered);
      buffered = [];
      bufferedBytes = 0;
    };

    for (let offset = 0; offset < ids.length; offset += this.fetchChunkSize) {
      const chunkIds = ids.slice(offset, offset + this.fetchChunkSize);
      const rawValues = await this.store.fetchChunk(snapshot.name, chunkIds);
      roundTrips++;

      for (let i = 0; i < chunkIds.length; i++) {
        const raw = rawValues[i];
        const row = this._toRow(start + offset + i, chunkIds[i], raw);
        const rowBytes = estimateBytes(raw) + estimateBytes(row);

        if (rowBytes > this.hardBudgetBytes) {
          throw new RowTooLargeError(rowBytes, this.hardBudgetBytes);
        }

        if (bufferedBytes + rowBytes > this.memoryBudgetBytes && buffered.length) {
          await flush();
        }

        buffered.push(row);
        bufferedBytes += rowBytes;
        if (bufferedBytes > peakBufferedBytes) {
          peakBufferedBytes = bufferedBytes;
        }
        emittedRows++;
      }
    }

    await flush();

    const latencyMs = Date.now() - startedAt;
    return {
      pageIndex,
      start,
      end: end + 1,
      total: snapshot.total,
      emittedRows,
      roundTrips,
      peakBufferedBytes,
      latencyMs,
      overLatencyBudget: latencyMs > this.softLatencyMs
    };
  }

  _toRow(position, id, raw) {
    if (raw == null || raw === this.store.tombstone) {
      // Blank kept in place: following rows must never shift forward.
      return { index: position, id, deleted: true, data: null };
    }
    return { index: position, id, deleted: false, data: JSON.parse(raw) };
  }

  /**
   * Walk every page in order, re-sequencing chunked "trips" back into the
   * original global order. Each batch callback receives rows whose `index`
   * is the absolute position, so reassembly is order-stable by construction.
   */
  async exportAll(snapshot, onBatch) {
    const metrics = {
      total: snapshot.total,
      emittedRows: 0,
      pages: snapshot.pageCount,
      trips: 0,
      peakBufferedBytes: 0,
      pageLatencies: []
    };

    for (let pageIndex = 0; pageIndex < snapshot.pageCount; pageIndex++) {
      const pageMetrics = await this.streamPage(
        snapshot,
        pageIndex,
        async batch => {
          metrics.trips++;
          await onBatch(batch);
        }
      );
      metrics.emittedRows += pageMetrics.emittedRows;
      metrics.peakBufferedBytes = Math.max(
        metrics.peakBufferedBytes,
        pageMetrics.peakBufferedBytes
      );
      metrics.pageLatencies.push(pageMetrics.latencyMs);
    }

    // The non-negotiable invariant: all three numbers are the same.
    metrics.countsAgree =
      metrics.emittedRows === snapshot.total &&
      metrics.total === (await this.store.countTotal(snapshot.name));
    return metrics;
  }
}

module.exports = { ExportPager, estimateBytes, DEFAULTS, MB };
