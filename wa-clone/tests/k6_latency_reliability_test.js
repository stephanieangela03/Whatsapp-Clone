// k6 load test - proves the two hardest-to-screenshot NFRs:
//   - Latency: messages delivered/accepted in <300ms
//   - Reliability: 99.9% of send requests succeed (2xx)
//
// Install k6: https://k6.io/docs/get-started/installation/
// Run:
//   BASE_USER=http://localhost:8081 BASE_CHAT=http://localhost:8082 \
//   k6 run tests/k6_latency_reliability_test.js
//
// Reads thresholds at the end of the run - k6 exits non-zero if they fail,
// which is your objective pass/fail evidence (screenshot the summary).

import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend } from "k6/metrics";

const BASE_USER = __ENV.BASE_USER || "http://localhost:8081";
const BASE_CHAT = __ENV.BASE_CHAT || "http://localhost:8082";

const sendMessageLatency = new Trend("send_message_latency", true);
const sendMessageSuccessRate = new Rate("send_message_success_rate");

export const options = {
  scenarios: {
    steady_load: {
      executor: "constant-vus",
      vus: 20,
      duration: "30s",
    },
  },
  thresholds: {
    // requirement: "Messages delivered in <300ms" -> p95 of the accept
    // latency must be under 300ms
    "send_message_latency": ["p(95)<300"],
    // requirement: "99.9% message delivery rate" -> request-level success
    // rate (2xx from POST /messages) must be >= 99.9%
    "send_message_success_rate": ["rate>=0.999"],
    "http_req_failed": ["rate<0.001"],
  },
};

// setup() runs once: register two users and log both of them in so every
// VU can reuse valid tokens instead of hammering /auth/register.
export function setup() {
  const suffix = Date.now();
  const userA = registerAndLogin(`loadtest_a_${suffix}`, `0800000${suffix % 100000}`);
  const userB = registerAndLogin(`loadtest_b_${suffix}`, `0800001${suffix % 100000}`);
  return { tokenA: userA.token, userAId: userA.id, userBId: userB.id };
}

function registerAndLogin(username, phone) {
  const regRes = http.post(
    `${BASE_USER}/auth/register`,
    JSON.stringify({ name: username, username, phone, password: "LoadTest123!" }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(regRes, { "register 201": (r) => r.status === 201 });
  const userId = JSON.parse(regRes.body).id;

  const loginRes = http.post(
    `${BASE_USER}/auth/login`,
    JSON.stringify({ username, password: "LoadTest123!" }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(loginRes, { "login 200": (r) => r.status === 200 });
  const token = JSON.parse(loginRes.body).accessToken;

  return { id: userId, token };
}

export default function (data) {
  const payload = JSON.stringify({
    receiver_id: data.userBId,
    content: `load test message ${__VU}-${__ITER} at ${Date.now()}`,
  });
  const params = {
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${data.tokenA}`,
    },
  };

  const res = http.post(`${BASE_CHAT}/messages`, payload, params);

  sendMessageLatency.add(res.timings.duration);
  const ok = res.status === 200;
  sendMessageSuccessRate.add(ok);

  check(res, {
    "status is 200": (r) => r.status === 200,
    "response has message id": (r) => {
      try {
        return JSON.parse(r.body).id !== undefined;
      } catch (e) {
        return false;
      }
    },
  });

  sleep(0.2);
}
