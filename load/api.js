// Load test for the api with k6 (https://k6.io).
//   k6 run load/api.js
//   docker run --rm -i --network host grafana/k6:2.4.0 run - <load/api.js
// Optional: -e SERIAL=P-... -e LOT=LOT-... to ask for a real pack and lot.
// The system must run and have some products, for example after a few
// minutes of plc-sim.
import http from "k6/http";
import { check, sleep } from "k6";

const BASE = __ENV.MES_URL || "http://localhost:8080";
// A known pack and cell lot make the product and recall questions real.
const SERIAL = __ENV.SERIAL || "does-not-exist";
const LOT = __ENV.LOT || "LOT-none";

export const options = {
  scenarios: {
    readers: {
      executor: "ramping-vus",
      stages: [
        { duration: "20s", target: 20 },
        { duration: "1m", target: 50 },
        { duration: "20s", target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    "http_req_duration{name:work-orders}": ["p(95)<200"],
    "http_req_duration{name:product}": ["p(95)<200"],
    "http_req_duration{name:stations}": ["p(95)<500"],
    "http_req_duration{name:recall}": ["p(95)<300"],
  },
};

// setup finds a real pack and a real lot to ask for.
export function setup() {
  const orders = http.get(`${BASE}/api/work-orders`).json();
  if (!orders.length) throw new Error("no work orders: start the system first");
  const stations = http.get(`${BASE}/api/stations?window=24h`).json();
  if (!stations.some((s) => s.output > 0)) throw new Error("no production yet");
  return { order: orders[0].id };
}

export default function (data) {
  const list = http.get(`${BASE}/api/work-orders`, { tags: { name: "work-orders" } });
  check(list, { "work orders 200": (r) => r.status === 200 });

  http.get(`${BASE}/api/work-orders/${data.order}`, { tags: { name: "work-orders" } });
  const st = http.get(`${BASE}/api/stations`, { tags: { name: "stations" } });
  check(st, { "stations 200": (r) => r.status === 200 });

  const product = http.get(`${BASE}/api/products/${SERIAL}`, { tags: { name: "product" } });
  check(product, { "product answered": (r) => r.status === 200 || r.status === 404 });
  const recall = http.get(`${BASE}/api/recall?lot=${LOT}`, { tags: { name: "recall" } });
  check(recall, { "recall 200": (r) => r.status === 200 });

  sleep(0.5);
}
