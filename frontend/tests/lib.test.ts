import assert from "node:assert/strict";
import { test } from "node:test";

import { cell, formatTime, humanise, share } from "../src/lib/format.ts";
import { alertHref, parseRoute } from "../src/lib/route.ts";

test("times are shown in UTC", () => {
  assert.equal(formatTime("2026-01-15T10:04:59.942+01:00"), "2026-01-15 09:04:59");
  assert.equal(formatTime("2026-01-15T09:04:59.942Z", true), "2026-01-15 09:04:59.942");
  assert.equal(formatTime("not a time"), "not a time");
});

test("names and missing values are readable", () => {
  assert.equal(humanise("OPPOSITE_EXECUTION"), "Opposite execution");
  assert.equal(cell(undefined), "—");
  assert.equal(cell(0), "0");
});

test("a meter never overflows", () => {
  assert.equal(share(15, 30), 0.5);
  assert.equal(share(40, 30), 1);
  assert.equal(share(1, 0), 0);
});

test("only well-formed alert links open the detail page", () => {
  const id = "6f1c2a9e-3b7d-5c51-9a2e-0d8f5b7c1e47";
  assert.deepEqual(parseRoute(alertHref(id)), { page: "alert", alertId: id });
  for (const hash of ["", "#/", "#/alerts/abc", `#/alerts/${id}/../x`, "#/nonsense"]) {
    assert.deepEqual(parseRoute(hash), { page: "queue" });
  }
});
