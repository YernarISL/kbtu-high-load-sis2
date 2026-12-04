// Load test for the leaderboard service (REST API), run as a Job inside the cluster (k8s/k6-job.yaml).
//   k6 run k8s/k6/load.js                                   full run, ~8 min, up to PEAK_RPS requests/s
//   k6 run -e BASE_URL=http://localhost:8080 -e SMOKE=1 -e SUBMIT_LB=1 k8s/k6/load.js
//       20 s check against a local app; SUBMIT_LB=1 (a closed board) makes writes answer 422 without writing
// The end-of-test summary has p95/p99 for every endpoint; k8s/load-test.sh logs the pod count next to it.
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://leaderboard:8080';
const PEAK = Number(__ENV.PEAK_RPS || 200);
const SMOKE = __ENV.SMOKE === '1';
const LB = 5;                 // leaderboard of the active season in db/seed/seed.sql
const SUBMIT_LB = Number(__ENV.SUBMIT_LB || LB);
const HOT_PLAYERS = 20000;    // the seed makes players with small ids play most, so they are ranked on board 5

const stages = SMOKE
    ? [{ duration: '20s', target: 10 }]
    : [
        { duration: '1m', target: Math.round(PEAK / 4) },   // warm-up
        { duration: '2m', target: PEAK },                   // ramp: CPU crosses 50% -> HPA adds pods
        { duration: '3m', target: PEAK },                   // hold: pods settle at the new count
        { duration: '1m', target: 0 },                      // ramp down (scale-down follows 1 min later)
    ];

// the 5 request types and their share of the traffic
const MIX = [
    ['top', 0.35], ['rank', 0.20], ['neighbors', 0.20], ['history', 0.10], ['submit', 0.15],
];
const thresholds = {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500', 'p(99)<1000'],
};
for (const [name] of MIX) {
    // a threshold per tag makes k6 keep a sub-metric for it, so the summary can report each endpoint
    thresholds[`http_req_duration{name:${name}}`] = ['p(99)<2000'];
    thresholds[`http_reqs{name:${name}}`] = ['count>=0'];
}

export const options = {
    discardResponseBodies: true,
    // a new connection per iteration: the Service balances connections, not requests, so reused connections
    // would keep hitting the first two pods and new pods would get no traffic
    noVUConnectionReuse: true,
    scenarios: {
        load: {
            executor: 'ramping-arrival-rate',
            startRate: SMOKE ? 5 : 10,
            timeUnit: '1s',
            preAllocatedVUs: 50,
            maxVUs: 500,
            stages,
        },
    },
    thresholds,
    summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// 404: a random player that is not ranked on the board; 422 only when writes go to a closed board (SUBMIT_LB)
const OK_STATUSES = SUBMIT_LB === LB ? [200, 202, 404] : [200, 202, 404, 422];
const ok = http.expectedStatuses(...OK_STATUSES);

function rand(n) {
    return 1 + Math.floor(Math.random() * n);
}

function hotPlayer() {
    return rand(HOT_PLAYERS);
}

function uuid() {
    const h = '0123456789abcdef';
    let s = '';
    for (let i = 0; i < 32; i++) s += h[Math.floor(Math.random() * 16)];
    return `${s.slice(0, 8)}-${s.slice(8, 12)}-4${s.slice(13, 16)}-a${s.slice(17, 20)}-${s.slice(20, 32)}`;
}

function pick() {
    let r = Math.random();
    for (const [name, share] of MIX) {
        if ((r -= share) < 0) return name;
    }
    return MIX[0][0];
}

export default function () {
    const name = pick();
    const params = { tags: { name }, responseCallback: ok, timeout: '5s' };
    let res;
    switch (name) {
        case 'top':
            // 20 different pages: mostly served by the @Cacheable page cache (5 s TTL)
            res = http.get(`${BASE}/v2/leaderboards/${LB}/top?limit=50&offset=${50 * (rand(20) - 1)}`, params);
            break;
        case 'rank':
            res = http.get(`${BASE}/v2/leaderboards/${LB}/players/${hotPlayer()}`, params);
            break;
        case 'neighbors':
            res = http.get(`${BASE}/v2/leaderboards/${LB}/players/${hotPlayer()}/neighbors?radius=5`, params);
            break;
        case 'history':
            res = http.get(`${BASE}/v2/players/${hotPlayer()}/matches?limit=20`, params);
            break;
        default: {
            const a = hotPlayer();
            let b = hotPlayer();
            if (b === a) b = a % HOT_PLAYERS + 1;
            const delta = 10 + rand(20);
            res = http.post(`${BASE}/v2/leaderboards/${SUBMIT_LB}/matches`, JSON.stringify({
                matchId: uuid(), finishedAtMs: Date.now(), durationMs: 600000,
                results: [
                    { playerId: a, scoreDelta: delta, isWin: true, placement: 1 },
                    { playerId: b, scoreDelta: -delta, isWin: false, placement: 2 },
                ],
            }), Object.assign({ headers: { 'Content-Type': 'application/json' } }, params));
        }
    }
    check(res, { 'expected status': (r) => OK_STATUSES.includes(r.status) });
}

// Compact report: p95/p99 per endpoint and in total (the default summary is not printed in --quiet mode).
export function handleSummary(data) {
    const m = data.metrics;
    const ms = (v) => (v === undefined ? '-' : `${v.toFixed(1)} ms`);
    const pad = (s, n) => String(s).padEnd(n);
    const lines = [];
    lines.push('');
    lines.push('================ k6 summary ================');
    lines.push(`${pad('endpoint', 12)}${pad('requests', 10)}${pad('p95', 12)}${pad('p99', 12)}${pad('max', 12)}`);
    for (const [name] of MIX) {
        const d = m[`http_req_duration{name:${name}}`];
        const c = m[`http_reqs{name:${name}}`];
        if (!d) continue;
        lines.push(`${pad(name, 12)}${pad(c ? c.values.count : '-', 10)}${pad(ms(d.values['p(95)']), 12)}`
            + `${pad(ms(d.values['p(99)']), 12)}${pad(ms(d.values.max), 12)}`);
    }
    const all = m.http_req_duration.values;
    lines.push(`${pad('ALL', 12)}${pad(m.http_reqs.values.count, 10)}${pad(ms(all['p(95)']), 12)}`
        + `${pad(ms(all['p(99)']), 12)}${pad(ms(all.max), 12)}`);
    lines.push(`throughput: ${m.http_reqs.values.rate.toFixed(1)} req/s, failed: `
        + `${(100 * m.http_req_failed.values.rate).toFixed(2)} %, dropped iterations: `
        + `${m.dropped_iterations ? m.dropped_iterations.values.count : 0}`);
    const failed = Object.entries(m).filter(([, v]) => v.thresholds && Object.values(v.thresholds).some((t) => !t.ok))
        .map(([k]) => k);
    lines.push(`thresholds: ${failed.length ? 'FAILED: ' + failed.join(', ') : 'all passed'}`);
    lines.push('============================================');
    return { stdout: lines.join('\n') + '\n' };
}
