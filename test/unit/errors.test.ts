import { describe, expect, it } from 'vitest';
import { CommitError, HandlerError, ParallelConsumerError } from '../../src/errors.js';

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
