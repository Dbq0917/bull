'use strict';

/**
 * Thrown when a single row is bigger than the whole memory budget.
 * Such a row cannot be streamed without crossing the hard cap, so the
 * caller has to raise the budget or shrink the payload.
 */
class RowTooLargeError extends Error {
  constructor(byteSize, budgetBytes) {
    super(
      `Row of ${byteSize} bytes exceeds the per-page memory budget of ${budgetBytes} bytes`
    );
    this.name = 'RowTooLargeError';
    this.byteSize = byteSize;
    this.budgetBytes = budgetBytes;
  }
}

/**
 * Thrown when a caller asks for a page that lies outside the snapshot.
 */
class PageOutOfRangeError extends Error {
  constructor(pageIndex, pageCount) {
    super(`Page ${pageIndex} is out of range, snapshot has ${pageCount} pages`);
    this.name = 'PageOutOfRangeError';
    this.pageIndex = pageIndex;
    this.pageCount = pageCount;
  }
}

module.exports = { RowTooLargeError, PageOutOfRangeError };
