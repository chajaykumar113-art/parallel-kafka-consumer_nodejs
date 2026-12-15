import type { KafkaMessage, ProducerRecord } from 'kafkajs';
import { describe, expect, it } from 'vitest';
import {
  DEAD_LETTER_HEADERS,
  KafkaJsDeadLetterSink,
  type KafkaJsProducer,
} from '../../../src/adapters/kafkajs/kafkajs-dead-letter.js';
import type { ConsumedMessage } from '../../../src/core/client-adapter.js';

function setup() {
  const sent: ProducerRecord[] = [];
  const producer = {
    send: (record: ProducerRecord) => {
      sent.push(record);
      return Promise.resolve([]);
    },
  } as unknown as KafkaJsProducer;
  const kafkaMessage: KafkaMessage = {
    offset: '41',
    key: Buffer.from('order-123'),
    value: Buffer.from('{"type":"ORDER_PAID"}'),
    timestamp: '0',
    attributes: 0,
    headers: { 'correlation-id': 'req-7f2c' },
  };
  const consumed: ConsumedMessage = {
    topic: 'order-events',
    partition: 2,
    offset: 41n,
    key: kafkaMessage.key,
    original: { topic: 'order-events', partition: 2, message: kafkaMessage },
  };
  return {
    sink: new KafkaJsDeadLetterSink(producer, 'order-events.dlq'),
    sent,
    consumed,
    kafkaMessage,
  };
}

describe('KafkaJsDeadLetterSink', () => {
  it('keeps the original key, value and headers and adds where it came from and why', async () => {
    const { sink, sent, consumed, kafkaMessage } = setup();
    await sink.send({
      message: consumed,
      reason: 'failed',
      attempts: 5,
      error: new TypeError('cannot read properties of undefined'),
    });

    expect(sent).toHaveLength(1);
    expect(sent[0]?.topic).toBe('order-events.dlq');
    const message = sent[0]?.messages[0];
    expect(message?.key).toBe(kafkaMessage.key);
    expect(message?.value).toBe(kafkaMessage.value);
    expect(message?.headers).toEqual({
      'correlation-id': 'req-7f2c',
      [DEAD_LETTER_HEADERS.topic]: 'order-events',
      [DEAD_LETTER_HEADERS.partition]: '2',
      [DEAD_LETTER_HEADERS.offset]: '41',
      [DEAD_LETTER_HEADERS.reason]: 'failed',
      [DEAD_LETTER_HEADERS.attempts]: '5',
      [DEAD_LETTER_HEADERS.error]: 'TypeError: cannot read properties of undefined',
    });
  });

  it('marks a parked message and adds no error header', async () => {
    const { sink, sent, consumed } = setup();
    await sink.send({ message: consumed, reason: 'parked', attempts: 0 });

    const headers = sent[0]?.messages[0]?.headers ?? {};
    expect(headers[DEAD_LETTER_HEADERS.reason]).toBe('parked');
    expect(headers[DEAD_LETTER_HEADERS.attempts]).toBe('0');
    expect(headers).not.toHaveProperty(DEAD_LETTER_HEADERS.error);
  });

  it('keeps the error short and without a stack trace', async () => {
    const { sink, sent, consumed } = setup();
    await sink.send({ message: consumed, reason: 'failed', attempts: 1, error: 'x'.repeat(5000) });

    const error = sent[0]?.messages[0]?.headers?.[DEAD_LETTER_HEADERS.error] as string;
    expect(error).toHaveLength(1000);
  });

  it('passes a failed write on, so the core retries and holds the commit', async () => {
    const consumed = setup().consumed;
    const failing = {
      send: () => Promise.reject(new Error('topic does not exist')),
    } as unknown as KafkaJsProducer;

    await expect(
      new KafkaJsDeadLetterSink(failing, 'missing').send({
        message: consumed,
        reason: 'failed',
        attempts: 1,
      }),
    ).rejects.toThrow('topic does not exist');
  });
});
