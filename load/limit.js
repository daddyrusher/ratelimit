// Sends more requests of one client than its limit allows and prints how many
// passed. e2e.sh compares that with the bound.
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const allowed = new Counter('allowed');
const refused = new Counter('refused');
const failed = new Counter('failed');

export const options = {
  // The same connections would stick to the pods that were there at the start.
  noVUConnectionReuse: true,
  scenarios: {
    client: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RPS || 500),
      timeUnit: '1s',
      duration: __ENV.DURATION || '20s',
      preAllocatedVUs: 100,
      maxVUs: 400,
      gracefulStop: '10s',
    },
  },
};

export default function () {
  const response = http.get(__ENV.URL, { headers: { 'X-Api-Key': __ENV.CLIENT }, timeout: '5s' });
  if (response.status === 200) {
    allowed.add(1);
  } else if (response.status === 429) {
    refused.add(1);
  } else {
    failed.add(1);
    console.error(`status ${response.status}: ${response.error}`);
  }
}

export function handleSummary(data) {
  const count = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
  const p95 = data.metrics.http_req_duration.values['p(95)'].toFixed(1);
  const seconds = (data.state.testRunDurationMs / 1000).toFixed(2);
  return {
    stdout: `RESULT ${count('allowed')} ${count('refused')} ${count('failed')} ${count('dropped_iterations')} ${seconds} ${p95}\n`,
  };
}
