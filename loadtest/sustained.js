/**
 * Sustained test — moderate load for 5 minutes to detect memory leaks,
 * GC pressure, and latency drift over time.
 *
 * Run: k6 run loadtest/sustained.js
 */
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Rate, Counter } from 'k6/metrics';

const latency       = new Trend('sustained_latency_ms', true);
const errorRate     = new Rate('error_rate');
const totalEvents   = new Counter('total_events_published');

export const options = {
    scenarios: {
        sustained: {
            executor: 'ramping-arrival-rate',
            startRate: 10,
            timeUnit: '1s',
            stages: [
                { duration: '30s', target: 100 },  // ramp up
                { duration: '4m',  target: 100 },  // hold
                { duration: '30s', target: 0   },  // ramp down
            ],
            preAllocatedVUs: 20,
            maxVUs: 100,
        },
    },
    thresholds: {
        sustained_latency_ms: ['p(50)<30', 'p(95)<100', 'p(99)<500'],
        error_rate:           ['rate<0.005'],
    },
};

const CONSUMER_URL = __ENV.CONSUMER_URL || 'http://localhost:8081';

const symbols = ['BTC-USD', 'ETH-USD', 'SOL-USD', 'EUR-USD', 'EUR-GBP'];
let seq = 0;

export default function () {
    const symbol  = symbols[__VU % symbols.length];
    const seqId   = ++seq;
    const payload = JSON.stringify([{
        eventId:    `sus-${symbol}-${seqId}`,
        symbol,
        price:      (50000 + Math.random() * 1000).toFixed(4),
        volume:     null,
        source:     'k6-sustained',
        timestamp:  new Date().toISOString(),
        sequenceId: seqId,
        eventType:  symbol.includes('-USD') && !symbol.startsWith('EUR') ? 'CRYPTO_PRICE' : 'FX_RATE',
    }]);

    const start = Date.now();
    const res   = http.post(`${CONSUMER_URL}/events`, payload, {
        headers: { 'Content-Type': 'application/json' },
    });
    latency.add(Date.now() - start);
    totalEvents.add(1);

    check(res, { 'status 204': (r) => r.status === 204 });
    errorRate.add(res.status >= 400);
}

export function handleSummary(data) {
    return {
        'loadtest/reports/sustained-summary.json': JSON.stringify(data, null, 2),
        stdout: textSummary(data, { indent: ' ', enableColors: true }),
    };
}

// bundled summary helper
function textSummary(data, opts) {
    const indent  = (opts && opts.indent)  || '';
    const metrics = data.metrics || {};
    const lines   = [`${indent}sustained load test summary:`];
    for (const [name, m] of Object.entries(metrics)) {
        if (m.type === 'trend') {
            lines.push(`${indent}  ${name}: p50=${m.values['p(50)']?.toFixed(2)}ms  p99=${m.values['p(99)']?.toFixed(2)}ms`);
        }
    }
    return lines.join('\n') + '\n';
}
