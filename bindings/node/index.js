'use strict';

const call = require('./build/orisun.node');

class OrisunError extends Error {
  constructor({ code, message }) {
    super(message);
    this.name = 'OrisunError';
    this.code = code;
  }
}

async function request(store, method, params) {
  const { result, error } = JSON.parse(await call(JSON.stringify({ store, method, params })));
  if (error) throw new OrisunError(error);
  return result;
}

// [{ order: '1', amount: { gt: 5 } }] asks for events that match every key of any
// one object.
function toCriteria(criteria = []) {
  return criteria.map((criterion) => ({
    tags: Object.entries(criterion).flatMap(([key, condition]) =>
      condition !== null && typeof condition === 'object'
        ? Object.entries(condition).map(([operator, value]) => ({ key, operator, value: String(value) }))
        : [{ key, value: String(condition) }]),
  }));
}

const toPosition = (position) =>
  position && { commit_position: position.commit, prepare_position: position.prepare };

const fromPosition = (position) => ({ commit: position.commit_position, prepare: position.prepare_position });

const fromEvent = (event) => ({
  type: event.event_type,
  data: JSON.parse(event.data),
  metadata: JSON.parse(event.metadata),
  position: fromPosition(event.position),
  writeId: event.write_id,
  createdAt: new Date(event.date_created),
});

class Store {
  #id;
  #closed;

  constructor(id) {
    this.#id = id;
  }

  async ensureBoundary(name, { description = '' } = {}) {
    await request(this.#id, 'ensure_boundary', { name, description });
  }

  async append({ boundary, events, consistency = [] }) {
    const result = await request(this.#id, 'append', {
      boundary,
      events: events.map(({ type, data = {}, metadata = {} }) => ({
        event_type: type,
        data: JSON.stringify(data),
        metadata: JSON.stringify(metadata),
      })),
      consistency: consistency.map(({ criteria, position }) => ({
        query: { criteria: toCriteria(criteria) },
        position: toPosition(position),
      })),
    });
    return fromPosition(result.position);
  }

  async read({ boundary, criteria, from, count = 0, descending = false }) {
    const { events } = await request(this.#id, 'read', {
      boundary,
      query: { criteria: toCriteria(criteria) },
      from_position: toPosition(from),
      count,
      direction: descending ? 1 : 0,
    });
    return events.map(fromEvent);
  }

  async latest({ boundary, criteria }) {
    const result = await request(this.#id, 'latest', { boundary, criteria: toCriteria(criteria) });
    return {
      events: result.matches.map(({ found, event }) => (found ? fromEvent(event) : null)),
      position: fromPosition(result.context_position),
    };
  }

  // Yields events after the given position, then new ones as they are saved. The
  // loop ends when the store closes. Leaving it releases the subscriber name.
  async *subscribe({ boundary, name, after, criteria }) {
    const subscription = await request(this.#id, 'subscribe', {
      boundary,
      subscriber_name: name,
      after_position: toPosition(after),
      query: { criteria: toCriteria(criteria) },
    });
    try {
      for (;;) {
        const { event } = await request(this.#id, 'next', subscription);
        if (!event) return;
        yield fromEvent(event);
      }
    } finally {
      await request(this.#id, 'unsubscribe', subscription).catch((error) => {
        if (error.code !== 'UNAVAILABLE') throw error; // Closing the store already did it.
      });
    }
  }

  close() {
    this.#closed ??= request(this.#id, 'close');
    return this.#closed;
  }
}

async function open({ dir, logLevel = 'warn' }) {
  const { store } = await request(0, 'open', { dir, log_level: logLevel });
  return new Store(store);
}

const BEGINNING = Object.freeze({ commit: 0, prepare: 0 });
const NOT_EXISTS = Object.freeze({ commit: -1, prepare: -1 });

module.exports = { open, OrisunError, BEGINNING, NOT_EXISTS };
