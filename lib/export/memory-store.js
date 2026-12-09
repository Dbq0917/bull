'use strict';

const { TOMBSTONE } = require('./redis-store');

/**
 * In-memory twin of RedisExportStore, sharing the exact same slot/index
 * semantics. Used by unit tests so the paging logic is verified without a
 * Redis dependency. `roundTrips` mirrors the number of Redis commands the
 * real adapter would issue.
 */
class MemoryExportStore {
  constructor() {
    this.indexes = new Map();
    this.data = new Map();
    this.tombstone = TOMBSTONE;
    this.roundTrips = 0;
  }

  _index(name) {
    if (!this.indexes.has(name)) {
      this.indexes.set(name, []);
    }
    return this.indexes.get(name);
  }

  _data(name) {
    if (!this.data.has(name)) {
      this.data.set(name, new Map());
    }
    return this.data.get(name);
  }

  async append(name, entries) {
    const index = this._index(name);
    const data = this._data(name);
    this.roundTrips++;
    const base = index.length;
    entries.forEach((entry, i) => {
      const id = `E${base + i}`;
      index.push(id);
      data.set(id, JSON.stringify(entry));
    });
    return index.length;
  }

  async markDeleted(name, id) {
    const data = this._data(name);
    if (!data.has(id)) {
      return false;
    }
    this.roundTrips++;
    data.set(id, TOMBSTONE);
    return true;
  }

  countTotal(name) {
    this.roundTrips++;
    return Promise.resolve(this._index(name).length);
  }

  indexRange(name, start, end) {
    this.roundTrips++;
    const index = this._index(name);
    return Promise.resolve(index.slice(start, end + 1));
  }

  fetchChunk(name, ids) {
    if (!ids.length) {
      return Promise.resolve([]);
    }
    this.roundTrips++;
    const data = this._data(name);
    return Promise.resolve(ids.map(id => (data.has(id) ? data.get(id) : null)));
  }
}

module.exports = { MemoryExportStore };
