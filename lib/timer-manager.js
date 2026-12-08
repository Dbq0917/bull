'use strict';

/**
  Timer Manager

  Keep track of timers to ensure that disconnect() is
  only called (via close()) at a time when it's safe
  to do so.

  Queues currently use two timers:

    - The first one is used for delayed jobs and is
    preemptible i.e. it is possible to close a queue
    while delayed jobs are still pending (they will
    be processed when the queue is resumed). This timer
    is cleared by close() and is not managed here.

    - The second one is used to lock Redis while
    processing jobs. These timers are short-lived,
    and there can be more than one active at a
    time.

  The lock timer executes Redis commands, which
  means we can't close queues while it's active i.e.
  this won't work:

    queue.process(function (job, jobDone) {
      handle(job);
      queue.disconnect().then(jobDone);
    })

  The disconnect() call closes the Redis connections; then, when
  a queue tries to perform the scheduled Redis commands,
  they block until a Redis connection becomes available...

  The solution is to close the Redis connections when there are no
  active timers i.e. when the queue is idle. This helper class keeps
  track of the active timers and executes any queued listeners
  whenever that count goes to zero.

  Since disconnect() simply can't work if there are active handles,
  its close() wrapper postpones closing the Redis connections
  until the next idle state. This means that close() can safely
  be called from anywhere at any time, even from within a job
  handler:

    queue.process(function (job, jobDone) {
      handle(job);
      queue.close();
      jobDone();
    })

  Implementation notes:

  Timers are stored in a Map keyed by a monotonically increasing
  numeric id, so set(), clear() and clearAll() are O(1) per timer
  regardless of how many timers are in flight, and the bookkeeping
  memory stays small (no uuid strings or per-timer wrapper objects).

  Idle listeners are only executed after the manager has transitioned
  to the idle state, so a listener that starts new timers cannot
  trick the manager into reporting idle while work is still pending,
  and a listener that calls whenIdle() is resolved immediately.
*/

function TimerManager() {
  this.idle = true;
  this.listeners = [];
  this.timers = new Map();
  this.nextId = 1;
  this.clearing = false;
}

/**
  Create a new timer (setTimeout).

  Expired timers are automatically cleared

  @param {String} name - Name of a timer key. Used only for debugging.
  @param {Number} delay - delay of timeout
  @param {Function} fn - Function to execute after delay
  @returns {Number} id - The timer id. Used to clear the timer,
  or null if the manager is being cleared and the timer was rejected.
*/
TimerManager.prototype.set = function(name, delay, fn) {
  if (this.clearing) {
    // Reject new timers while a clearAll() sweep is in progress so
    // that no timer is left unaccounted for. Callers must treat a
    // null id as "timer not scheduled" and clear() ignores it.
    return null;
  }

  const id = this.nextId++;
  const timer = setTimeout(timeoutHandler, delay, this, id, fn);

  this.timers.set(id, timer);
  this.idle = false;
  return id;
};

function timeoutHandler(manager, id, fn) {
  manager.clear(id);
  try {
    fn();
  } catch (err) {
    console.error(err);
  }
}

/**
  Clear a timer (clearTimeout).

  Queued listeners are executed if there are no
  remaining timers
*/
TimerManager.prototype.clear = function(id) {
  const timer = this.timers.get(id);
  if (timer === undefined) {
    return;
  }
  clearTimeout(timer);
  this.timers.delete(id);
  this.checkIdle();
};

TimerManager.prototype.clearAll = function() {
  this.clearing = true;
  try {
    // Map iteration visits entries added while iterating, and set()
    // rejects new timers during the sweep, so no timer can be left
    // behind unaccounted for.
    for (const [id, timer] of this.timers) {
      clearTimeout(timer);
      this.timers.delete(id);
    }
  } finally {
    this.clearing = false;
  }
  this.checkIdle();
};

/**
 * Returns a promise that resolves when there are no active timers.
 */
TimerManager.prototype.whenIdle = function() {
  return new Promise(resolve => {
    if (this.idle) {
      resolve();
    } else {
      this.listeners.push(resolve);
    }
  });
};

/**
  Executes queued listeners if the manager just became idle.

  The manager is marked idle and the listener queue is detached
  *before* running any listener, so that:

  - a listener starting new timers correctly marks the manager as
    busy again (idle is never reported while timers are pending);
  - a listener calling whenIdle() resolves immediately instead of
    being queued forever.
*/
TimerManager.prototype.checkIdle = function() {
  if (this.idle || this.timers.size !== 0) {
    return;
  }
  this.idle = true;
  const listeners = this.listeners;
  if (listeners.length === 0) {
    return;
  }
  this.listeners = [];
  for (let i = 0; i < listeners.length; i++) {
    listeners[i]();
  }
};

module.exports = TimerManager;
