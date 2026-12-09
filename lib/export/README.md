# Paged detail-ledger export

Streaming, memory-bounded paging over a Redis-backed detail ledger. It
replaces the previous "one Redis request per row" export with chunked bulk
reads, keeps three counts identical, and never lets a deleted row shift the
rows after it.

## The rules this module enforces

1. **One number everywhere.** The detail row count, the Redis-recorded count
   and the total reported to finance are all derived from the same stable
   index slot count. A snapshot reads it once and reuses it for the whole
   export, so rows deleted mid-export cannot change the reported total.
2. **Deletes leave a blank in place.** Deleting marks the data slot with a
   tombstone but never removes its position from the index. The blank is
   emitted at the original `index`; later rows keep their positions and never
   shift forward. A missing payload is treated the same way.
3. **Splits re-sequence in original order.** When a page crosses the memory
   budget it is flushed in several trips. Every emitted row carries its
   absolute `index`, so `exportAll` reassembles the trips back into the exact
   global order.

## Redis layout

- `<prefix>:<name>:index` — `LIST`, append-only sequence of entry ids. Slots
  are never removed or compacted, so list position is the permanent logical
  position and `LLEN` is the authoritative row count.
- `<prefix>:<name>:data` — `HASH`, entry id to JSON payload. A delete
  overwrites the payload with the tombstone marker instead of deleting the
  field, preserving the slot.

## Why the latency drops

The old path issued one command per row, so a 5000-row page meant 5000
round trips. A page now issues one `LRANGE` for the id window plus
`ceil(pageSize / fetchChunkSize)` `HMGET` bulk reads — 11 round trips by
default for a 5000-row page. Measured against local Redis a full page lands
around 50–60 ms, inside the 100 ms target (soft guard 120 ms).

## Why memory stays bounded

Rows are pulled in fixed chunks and streamed out through an awaited batch
callback, so a slow consumer applies backpressure. Buffered bytes are
estimated from JSON byte length; when adding a row would cross
`memoryBudgetBytes` the buffer is flushed first. The hard ceiling is
`memoryBudgetBytes * (1 + memoryToleranceRatio)` — 50 MB with a 10% tolerance
by default, i.e. 55 MB max for a 5000-row page. A single row larger than the
hard ceiling throws `RowTooLargeError` rather than silently breaking the cap.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `pageSize` | `5000` | Rows per logical page. |
| `memoryBudgetBytes` | `50 * 1024 * 1024` | Soft per-page buffer budget. |
| `memoryToleranceRatio` | `0.1` | Allowed overshoot before the hard cap. |
| `fetchChunkSize` | `500` | Rows per `HMGET` round trip. |
| `maxPageLatencyMs` | `100` | Latency target, surfaced in metrics. |
| `softLatencyMs` | `120` | Guard that flags `overLatencyBudget`. |

## Usage

```js
const { ExportPager, RedisExportStore } = require('./lib/export');

const store = new RedisExportStore(redisClient, { prefix: 'export' });
const pager = new ExportPager(store);

await store.append('ledger', entries);
const snapshot = await pager.openSnapshot('ledger');

await pager.exportAll(snapshot, async batch => {
  // write batch to the file/HTTP response; awaited => backpressure
});
```
