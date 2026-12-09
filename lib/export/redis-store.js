'use strict';

const TOMBSTONE = '__tombstone__';

/**
 * Redis layout for an export ledger named `name`:
 *
 *   <prefix>:<name>:index  LIST   stable append-only sequence of entry ids.
 *                                      Deletions never remove list elements,
 *                                      the id slot is kept to preserve order.
 *   <prefix>:<name>:data   HASH   entryId -> JSON payload. A deleted entry
 *                                      stores the TOMBSTONE marker instead.
 *
 * Because slots are never removed or compacted, list position == logical
 * position forever, and `llen(index)` always equals the number of rows the
 * finance report must show, deleted rows included.
 */
class RedisExportStore {
  constructor(client, options) {
    options = options || {};
    this.client = client;
    this.prefix = options.prefix || 'export';
    this.tombstone = TOMBSTONE;
  }

  _indexKey(name) {
    return `${this.prefix}:${name}:index`;
  }

  _dataKey(name) {
    return `${this.prefix}:${name}:data`;
  }

  /**
   * Append entries in one round trip. The index order is the canonical
   * order used for every later page.
   * @returns {Promise<number>} authoritative total after the append
   */
  async append(name, entries) {
    if (!entries.length) {
      return this.countTotal(name);
    }

    const indexKey = this._indexKey(name);
    const dataKey = this._dataKey(name);
    const ids = new Array(entries.length);

    const multi = this.client.multi();
    for (let i = 0; i < entries.length; i++) {
      const id = `E${Date.now().toString(36)}${i}${Math.random()
        .toString(36)
        .slice(2, 8)}`;
      ids[i] = id;
      multi.rpush(indexKey, id);
      multi.hset(dataKey, id, JSON.stringify(entries[i]));
    }
    await multi.exec();

    return this.countTotal(name);
  }

  /**
   * Mark an entry deleted without touching its index slot.
   * @returns {Promise<boolean>} true when the entry existed and was marked
   */
  async markDeleted(name, id) {
    const dataKey = this._dataKey(name);
    const result = await this.client.hset(dataKey, id, TOMBSTONE);
    return result === 1;
  }

  /**
   * Authoritative row count. Counts slots, not live payloads, so deletions
   * do not change it.
   */
  countTotal(name) {
    return this.client.llen(this._indexKey(name));
  }

  /**
   * Read the stable id window for a page in one round trip.
   */
  indexRange(name, start, end) {
    return this.client.lrange(this._indexKey(name), start, end);
  }

  /**
   * Fetch payloads for a bounded chunk of ids in one round trip. Missing or
   * deleted entries come back as null / tombstone and stay in their slot.
   */
  fetchChunk(name, ids) {
    if (!ids.length) {
      return Promise.resolve([]);
    }
    return this.client.hmget(this._dataKey(name), ...ids);
  }
}

module.exports = { RedisExportStore, TOMBSTONE };
