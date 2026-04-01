/**
 * Burst test — simulates sudden traffic spike (10× normal load for 10s) after
 * a warm-up period, then returns to baseline. Validates back-pressure behaviour.
 *
 * Run: k6 run loadtest/burst.js
 */
import http from 'k6/http';
import { check } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const burstLatency = new Trend('burst_latency_ms', true);
const errorRate    = new Rate('error_rate');

export const options = {
    scenarios: {
        baseline: {
            executor: 'constant-arrival-rate',
            rate: 50,
            timeUnit: '1s',
            duration: '20s',
            startTime: '0s',
            preAllocatedVUs: 10,
            maxVUs: 50,
            tags: { phase: 'baseline' },
        },
        spike: {
            executor: 'constant-arrival-rate',
            rate: 500,
            timeUnit: '1s',
            duration: '10s',
            startTime: '20s',
            preAllocatedVUs: 50,
            maxVUs: 300,
            tags: { phase: 'spike' },
        },
        recovery: {
            executor: 'constant-arrival-rate',
            rate: 50,
            timeUnit: '1s',
            duration: '20s',
            startTime: '30s',
            preAllocatedVUs: 10,
            maxVUs: 50,
            tags: { phase: 'recovery' },
        },
    },
    thresholds: {
        'burst_latency_ms{phase:baseline}':  ['p(99)<100'],
        'burst_latency_ms{phase:spike}':     ['p(99)<2000'],
        'burst_latency_ms{phase:recovery}':  ['p(99)<200'],
        error_rate: ['rate<0.05'],
    },
};

const CONSUMER_URL = __ENV.CONSUMER_URL || 'http://localhost:8081';

function makeEvents(count) {
    return Array.from({ length: count }, (_, i) => ({
        eventId:    `burst-${Date.now()}-${i}`,
        symbol:     'BTC-USD',
        price:      '65000.00',
        volume:     '10.0',
        source:     'k6-burst',
        timestamp:  new Date().toISOString(),
        sequenceId: Date.now() + i,
        eventType:  'CRYPTO_PRICE',
    }));
}

export default function () {
    const payload = JSON.stringify(makeEvents(5));

    const start = Date.now();
    const res = http.post(`${CONSUMER_URL}/events`, payload, {
        headers: { 'Content-Type': 'application/json' },
    });
    burstLatency.add(Date.now() - start);

    check(res, { 'accepted': (r) => r.status === 204 || r.status === 200 });
    errorRate.add(res.status >= 400);
}
