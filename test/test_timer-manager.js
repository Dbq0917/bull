'use strict';

const expect = require('chai').expect;
const TimerManager = require('../lib/timer-manager');

describe('TimerManager', () => {
  let manager;

  beforeEach(() => {
    manager = new TimerManager();
  });

  afterEach(() => {
    manager.clearAll();
  });

  it('starts idle and resolves whenIdle immediately', async () => {
    expect(manager.idle).to.be.true;
    await manager.whenIdle();
  });

  it('is not idle while a timer is pending', async () => {
    const id = manager.set('test', 10000, () => {});
    expect(manager.idle).to.be.false;

    let resolved = false;
    manager.whenIdle().then(() => {
      resolved = true;
    });

    await new Promise(resolve => setImmediate(resolve));
    expect(resolved).to.be.false;

    manager.clear(id);
    expect(manager.idle).to.be.true;
    await manager.whenIdle();
    expect(resolved).to.be.true;
  });

  it('auto-clears expired timers and executes the callback', async () => {
    let called = false;
    manager.set('test', 10, () => {
      called = true;
    });
    expect(manager.idle).to.be.false;

    await manager.whenIdle();
    expect(called).to.be.true;
    expect(manager.timers.size).to.be.equal(0);
  });

  it('ignores clearing unknown or null ids', () => {
    manager.set('test', 10000, () => {});
    expect(() => {
      manager.clear('no-such-id');
      manager.clear(null);
      manager.clear(undefined);
    }).to.not.throw();
    expect(manager.idle).to.be.false;
  });

  it('resolves all queued listeners when the last timer is cleared', async () => {
    const id1 = manager.set('test', 10000, () => {});
    const id2 = manager.set('test', 10000, () => {});

    const resolutions = [];
    manager.whenIdle().then(() => resolutions.push(1));
    manager.whenIdle().then(() => resolutions.push(2));
    manager.whenIdle().then(() => resolutions.push(3));

    manager.clear(id1);
    await new Promise(resolve => setImmediate(resolve));
    expect(resolutions).to.be.empty;

    manager.clear(id2);
    await manager.whenIdle();
    expect(resolutions).to.have.length(3);
  });

  it('does not report idle if a listener starts a new timer', async () => {
    manager.set('test', 10000, () => {});

    let secondId;
    const idleEvents = [];
    manager.whenIdle().then(() => {
      idleEvents.push('first');
      // A listener starting new work must mark the manager busy again.
      secondId = manager.set('test', 10000, () => {});
    });
    manager.whenIdle().then(() => {
      // This listener runs while the second timer is pending; it must
      // not observe or cause an idle state for that timer.
      idleEvents.push('second');
    });

    manager.clearAll();
    await new Promise(resolve => setImmediate(resolve));

    expect(idleEvents).to.be.deep.equal(['first', 'second']);
    expect(manager.idle).to.be.false;
    expect(manager.timers.size).to.be.equal(1);

    let idleAgain = false;
    manager.whenIdle().then(() => {
      idleAgain = true;
    });
    await new Promise(resolve => setImmediate(resolve));
    expect(idleAgain).to.be.false;

    manager.clear(secondId);
    await manager.whenIdle();
    expect(idleAgain).to.be.true;
  });

  it('resolves whenIdle called from within an idle listener', async () => {
    manager.set('test', 10000, () => {});

    let innerResolved = false;
    manager.whenIdle().then(() => {
      manager.whenIdle().then(() => {
        innerResolved = true;
      });
    });

    manager.clearAll();
    await manager.whenIdle();
    await new Promise(resolve => setImmediate(resolve));
    expect(innerResolved).to.be.true;
  });

  it('clearAll clears every pending timer and resolves idle listeners', async () => {
    const fired = [];
    for (let i = 0; i < 100; i++) {
      manager.set('test', 1, () => fired.push(i));
    }

    const idlePromise = manager.whenIdle();
    manager.clearAll();

    expect(manager.timers.size).to.be.equal(0);
    expect(manager.idle).to.be.true;
    await idlePromise;

    // Cleared timers must never fire.
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(fired).to.be.empty;
  });

  it('rejects new timers while a clearAll sweep is in progress', () => {
    manager.set('test', 10000, () => {});

    manager.clearing = true;
    const rejectedId = manager.set('test', 10000, () => {});
    manager.clearing = false;

    expect(rejectedId).to.be.null;
    expect(manager.timers.size).to.be.equal(1);

    // Clearing a rejected id is a harmless no-op.
    manager.clear(rejectedId);
    expect(manager.timers.size).to.be.equal(1);
  });

  it('clears 20000 timers in linear time', function() {
    this.timeout(5000);

    const count = 20000;
    for (let i = 0; i < count; i++) {
      manager.set('lockExtender', 10000, () => {});
    }
    expect(manager.timers.size).to.be.equal(count);

    const start = Date.now();
    manager.clearAll();
    const elapsed = Date.now() - start;

    expect(manager.timers.size).to.be.equal(0);
    expect(manager.idle).to.be.true;
    // Generous upper bound; the target is well under 80ms and the old
    // quadratic implementation took orders of magnitude longer.
    expect(elapsed).to.be.below(1000);
  });

  it('clears individual timers in constant time with many timers pending', function() {
    this.timeout(5000);

    const count = 20000;
    const ids = [];
    for (let i = 0; i < count; i++) {
      ids.push(manager.set('lockExtender', 10000, () => {}));
    }

    const start = process.hrtime.bigint();
    for (let i = 0; i < count; i++) {
      manager.clear(ids[i]);
    }
    const elapsedNs = Number(process.hrtime.bigint() - start);

    expect(manager.timers.size).to.be.equal(0);
    // 5us per clear is the target; keep a loose bound to avoid flakiness
    // while still catching the old O(n) _.size() scan (~500us per clear).
    expect(elapsedNs / count).to.be.below(50000);
  });
});
