import http from "k6/http";
import { check } from "k6";

// Reuse your two real account UUIDs from earlier
const FROM_ACCOUNT = "dc13cbc9-61cd-44bb-8e02-de0b244c7ffc";
const TO_ACCOUNT = "0f9e8eaf-10e5-4afb-9278-8e9c3fbc1496";

export const options = {
  stages: [
    { duration: "10s", target: 50 }, // ramp up to 50 virtual users
    { duration: "20s", target: 200 }, // ramp up to 200 virtual users
    { duration: "10s", target: 0 }, // ramp back down to 0
  ],
};

// Generates a random UUID-like string so every request has a unique reference_id,
// otherwise your idempotency check would silently skip every request after the first.
function randomUUID() {
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, function (c) {
    const r = (Math.random() * 16) | 0;
    const v = c === "x" ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

export default function () {
  const payload = JSON.stringify({
    from_account_id: FROM_ACCOUNT,
    to_account_id: TO_ACCOUNT,
    amount: 1,
    reference_id: randomUUID(),
  });

  const params = {
    headers: { "Content-Type": "application/json" },
  };

  const res = http.post(
    "http://localhost:8080/api/v1/transactions",
    payload,
    params,
  );

  check(res, {
    "status is 202": (r) => r.status === 202,
  });
}
