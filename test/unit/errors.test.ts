import { describe, expect, it } from 'vitest';
import {
  CommitError,
  DeadLetterError,
  HandlerError,
  HandlerTimeoutError,
  ParallelConsumerError,
  ShutdownTimeoutError,
} from '../../src/errors.js';

describe('HandlerError', () => {
  it('carries the message position and the original error', () => {
    const cause = new Error('payment API down');
    const err = new HandlerError({ topic: 'order-events', partition: 2, offset: '41' }, cause);

    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err.name).toBe('HandlerError');
    expect(err).toMatchObject({ topic: 'order-events', partition: 2, offset: '41', cause });
    expect(err.message).toContain('order-events[2] at offset 41');
  });
});

describe('HandlerError attempts', () => {
  const where = { topic: 'order-events', partition: 2, offset: '41' };

  it('says when the message will be retried', () => {
    const err = new HandlerError(where, null, { attempt: 3, willRetry: true });

    expect(err).toMatchObject({ attempt: 3, willRetry: true });
    expect(err.message).toContain('(attempt 3). It will be retried.');
  });

  it('says when it is not retried because the consumer is stopping', () => {
    const err = new HandlerError(where, null, { attempt: 1, willRetry: false });

    expect(err.message).toContain('runs again after a restart');
  });

  it('defaults to a first attempt that is not retried', () => {
    expect(new HandlerError(where, null)).toMatchObject({ attempt: 1, willRetry: false });
  });
});

describe('CommitError', () => {
  it('keeps the original error and says it will be retried', () => {
    const cause = new Error('coordinator not available');
    const err = new CommitError(cause);

    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err.name).toBe('CommitError');
    expect(err.cause).toBe(cause);
    expect(err.message).toContain('retried');
  });
});

describe('ParallelConsumerError', () => {
  it('is a real Error with our name and message', () => {
    const err = new ParallelConsumerError('boom');

    expect(err).toBeInstanceOf(Error);
    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err.name).toBe('ParallelConsumerError');
    expect(err.message).toBe('boom');
  });

  it('keeps the original error as cause', () => {
    const original = new Error('broker down');
    const err = new ParallelConsumerError('commit failed', { cause: original });

    expect(err.cause).toBe(original);
  });
});

describe('ShutdownTimeoutError', () => {
  it('says how many handlers were still running and what happens to them', () => {
    const err = new ShutdownTimeoutError(3, 30_000);

    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err.name).toBe('ShutdownTimeoutError');
    expect(err.unfinished).toBe(3);
    expect(err.message).toContain('waited 30000 ms, but 3 handler(s)');
    expect(err.message).toContain('run again after the next start');
  });
});

describe('DeadLetterError', () => {
  it('carries the position and says the commit waits for the DLQ write', () => {
    const cause = new Error('topic does not exist');
    const err = new DeadLetterError({ topic: 'order-events', partition: 1, offset: '9' }, cause);

    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err).toMatchObject({
      name: 'DeadLetterError',
      topic: 'order-events',
      partition: 1,
      offset: '9',
      cause,
    });
    expect(err.message).toContain('not committed until the message is stored');
  });
});

describe('HandlerTimeoutError', () => {
  it('names the limit and says how to fix it', () => {
    const err = new HandlerTimeoutError(10_000);

    expect(err).toBeInstanceOf(ParallelConsumerError);
    expect(err.name).toBe('HandlerTimeoutError');
    expect(err.timeoutMs).toBe(10_000);
    expect(err.message).toContain('handlerTimeoutMs (10000 ms)');
    expect(err.message).toContain('raise handlerTimeoutMs');
  });
});
