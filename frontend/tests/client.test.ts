import assert from "node:assert/strict";
import { test } from "node:test";

import { alertsUrl, ApiError, fetchAlert, fetchAlerts, NO_FILTERS } from "../src/api/client.ts";

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

test("empty filters are left out of the query", () => {
  assert.equal(alertsUrl(NO_FILTERS, 25, null), "/api/v1/alerts?limit=25");
});

test("filters and cursor are encoded", () => {
  const url = alertsUrl(
    { severity: "HIGH", account_id: " ACC-1&limit=999 ", instrument_id: "", min_score: "70" },
    25,
    "abc==",
  );
  const query = new URL(url, "http://x").searchParams;
  assert.equal(query.get("account_id"), "ACC-1&limit=999");
  assert.deepEqual(query.getAll("limit"), ["25"]);
  assert.equal(query.get("severity"), "HIGH");
  assert.equal(query.get("min_score"), "70");
  assert.equal(query.get("cursor"), "abc==");
});

test("a successful response is returned", async () => {
  const page = { items: [], next_cursor: null };
  const result = await fetchAlerts(NO_FILTERS, 25, null, undefined, async () => json(page));
  assert.deepEqual(result, page);
});

test("the alert id cannot change the path", async () => {
  let requested = "";
  await fetchAlert("../events?x=1", undefined, async (url) => {
    requested = url;
    return json({});
  });
  assert.equal(requested, "/api/v1/alerts/..%2Fevents%3Fx%3D1");
});

const failure = async (respond: () => Promise<Response>) => {
  try {
    await fetchAlerts(NO_FILTERS, 25, null, undefined, respond);
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return error;
  }
  assert.fail("expected an error");
};

test("a structured API error keeps its code and field details", async () => {
  const body = {
    error: {
      code: "INVALID_REQUEST",
      message: "request validation failed",
      details: [{ field: "query.min_score", message: "too high" }],
    },
  };
  const error = await failure(async () => json(body, 422));
  assert.equal(error.code, "INVALID_REQUEST");
  assert.equal(error.message, "query.min_score: too high");
});

test("a proxy error or a network failure reads as the API being unreachable", async () => {
  for (const respond of [
    async () => new Response("", { status: 502 }),
    async () => {
      throw new TypeError("fetch failed");
    },
  ]) {
    assert.equal((await failure(respond)).code, "UNREACHABLE");
  }
});

test("a cancelled request is not reported as an API failure", async () => {
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    fetchAlerts(NO_FILTERS, 25, null, controller.signal, async () => {
      throw new DOMException("aborted", "AbortError");
    }),
    { name: "AbortError" },
  );
});
