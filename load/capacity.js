// Raises the load step by step and prints a line for each step. Requests are
// sent on schedule whether or not earlier ones were answered.
import http from 'k6/http';

const steps = (__ENV.STEPS || '4000,8000,16000,24000,32000,40000').split(',').map(Number);
const seconds = Number(__ENV.STEP_SECONDS || 8);

export const options = {
  discardResponseBodies: true,
  scenarios: {},
  thresholds: {},
  summaryTrendStats: ['p(50)', 'p(99)', 'count'],
};
steps.forEach((rps, i) => {
  const name = `rps${rps}`;
  options.scenarios[name] = {
    executor: 'constant-arrival-rate',
    rate: rps,
    timeUnit: '1s',
    duration: `${seconds}s`,
    startTime: `${i * (seconds + 1)}s`,
    preAllocatedVUs: 400,
    maxVUs: 400,
    gracefulStop: '1s',
  };
  // Without a threshold the summary has no numbers for a single step.
  options.thresholds[`http_req_duration{scenario:${name}}`] = ['p(99)>=0'];
  options.thresholds[`http_req_failed{scenario:${name}}`] = ['rate>=0'];
});

// 429 is a right answer here.
http.setResponseCallback(http.expectedStatuses(200, 429));

export default function () {
  http.request(__ENV.METHOD || 'GET', __ENV.URL, null, { headers: { 'X-Api-Key': 'capacity' }, timeout: '5s' });
}

export function handleSummary(data) {
  let out = '';
  for (const rps of steps) {
    const time = data.metrics[`http_req_duration{scenario:rps${rps}}`].values;
    const failed = data.metrics[`http_req_failed{scenario:rps${rps}}`].values;
    out += `STEP ${rps} ${Math.round(time.count / seconds)} ${time['p(50)'].toFixed(2)} ${time['p(99)'].toFixed(2)} ${(failed.rate * 100).toFixed(2)}\n`;
  }
  return { stdout: out };
}
