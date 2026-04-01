/**
 * Throughput test — sustained load at target RPS to measure steady-state
 * event ingestion capacity.
 *
 * Target: 500 req/s for 60s → measures p50/p99 latency and error rate.
 *
 * Run: k6 run loadtest/throughput.js
 */
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const publishLatency = new Trend('publish_latency_ms', true);
const errorRate      = new Rate('error_rate');

export const options = {
    scenarios: {
        throughput: {
            executor: 'constant-arrival-rate',
            rate: 500,
            timeUnit: '1s',
            duration: '60s',
            preAllocatedVUs: 50,
            maxVUs: 200,
        },
    },
    thresholds: {
        publish_latency_ms: ['p(50)<50', 'p(99)<200'],
        error_rate:         ['rate<0.01'],
        http_req_duration:  ['p(99)<300'],
    },
};

const PRODUCER_URL = __ENV.PRODUCER_URL || 'http://localhost:8080';

function makeEvent(symbol, seqId) {
    return {
        eventId:    `thr-${symbol}-${seqId}-${Date.now()}`,
        symbol,
        price:      (Math.random() * 100000).toFixed(8),
        volume:     (Math.random() * 1000).toFixed(4),
        source:     'k6-throughput',
        timestamp:  new Date().toISOString(),
        sequenceId: seqId,
        eventType:  'CRYPTO_PRICE',
    };
}

const symbols = ['BTC-USD', 'ETH-USD', 'SOL-USD', 'XRP-USD', 'ADA-USD'];
let seq = 0;

export default function () {
    const symbol = symbols[Math.floor(Math.random() * symbols.length)];
    const payload = JSON.stringify([makeEvent(symbol, ++seq)]);

    const start = Date.now();
    const res = http.post(`${PRODUCER_URL}/relay/register`, payload, {
        headers: { 'Content-Type': 'application/json' },
        tags:    { name: 'publish_event' },
    });
    publishLatency.add(Date.now() - start);

    check(res, { 'status 2xx': (r) => r.status >= 200 && r.status < 300 });
    errorRate.add(res.status >= 400);
}
