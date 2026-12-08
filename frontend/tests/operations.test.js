import assert from "node:assert/strict";
import { test } from "node:test";
import fs from "node:fs";
import { JSDOM } from "jsdom";
import { renderResult, renderEventDetails } from "../render.js";
import { mountQueuePanel, renderQueueEntry } from "../operations.js";

const dom = new JSDOM("<!doctype html><body></body>");
globalThis.document = dom.window.document;
globalThis.Event = dom.window.Event;
const tick = () => new Promise(resolve => setTimeout(resolve, 0));
const event = { id: "event-1", collection: "logs_2026120812", service: "checkout", source: "webhook",
  timestamp: "2026-12-08T12:00:00Z", severity: "ERROR", message: "payment timeout", raw: { request_id: "req-123" } };
const detail = { event, before: [], after: [], window_seconds: 300 };
const entry = { id: "123-0", status: "failed", fields: { message: "failed log", retry_count: "6", last_error: "database offline" }, raw: {} };

test("event details preserve malicious raw JSON and context as literal text", () => {
  const attack = '<img src=x onerror="alert(1)">';
  const body = renderEventDetails({ ...detail, event: { ...event, raw: { content: attack } },
    before: [{ ...event, id: "older", message: attack }], after: [{ ...event, id: "newer" }] });
  assert.equal(body.querySelectorAll("img,[onerror]").length, 0);
  assert.ok(body.textContent.includes(attack));
  assert.equal(body.querySelectorAll(".context-anchor").length, 1);
  assert.equal(body.querySelectorAll(".result").length, 3);
});

test("legacy raw payload absence has an explicit explanation", () => {
  const body = renderEventDetails({ ...detail, event: { ...event, raw: null } });
  assert.ok(body.textContent.includes("Raw payload was not retained"));
});

test("expanding an event loads details once and caches the result", async () => {
  let calls = 0;
  const row = renderResult(event, "", { loadDetails: async () => { calls++; return detail; } });
  const details = row.querySelector("details");
  details.open = true;
  details.dispatchEvent(new Event("toggle"));
  await tick();
  details.open = false;
  details.dispatchEvent(new Event("toggle"));
  details.open = true;
  details.dispatchEvent(new Event("toggle"));
  await tick();
  assert.equal(calls, 1);
  assert.ok(row.textContent.includes("req-123"));
});

test("event detail loading failures can be retried", async () => {
  let calls = 0;
  const row = renderResult(event, "", { loadDetails: async () => {
    if (++calls === 1) throw new Error("offline");
    return detail;
  } });
  const details = row.querySelector("details");
  details.open = true;
  details.dispatchEvent(new Event("toggle"));
  await tick();
  assert.ok(row.textContent.includes("Could not load event"));
  details.open = false;
  details.dispatchEvent(new Event("toggle"));
  details.open = true;
  details.dispatchEvent(new Event("toggle"));
  await tick();
  assert.ok(row.textContent.includes("req-123"));
});

test("queue fields and failures cannot inject HTML; replayed entries cannot be selected", () => {
  const attack = "<svg onload=alert(1)>";
  const row = renderQueueEntry({ ...entry, status: "replayed", fields: { message: attack, last_error: attack }, raw: { content: attack } }, "dlq", () => {});
  assert.equal(row.querySelectorAll("svg,[onload]").length, 0);
  assert.ok(row.textContent.includes(attack));
  assert.ok(row.querySelector("input").disabled);
});

function panel() {
  const markup = fs.readFileSync(new URL("../index.html", import.meta.url), "utf8");
  return new JSDOM(markup).window.document.querySelector("#queue-panel");
}

test("selected dead letters replay, refresh, and cannot be replayed again", async () => {
  const root = panel();
  const calls = [];
  let replayed = false;
  const controller = mountQueuePanel(root, async (path, options) => {
    calls.push([path, options]);
    if (options?.method === "POST") {
      assert.deepEqual(JSON.parse(options.body), { ids: [entry.id] });
      replayed = true;
      return { results: [{ id: entry.id, status: "replayed" }] };
    }
    return { items: [{ ...entry, status: replayed ? "replayed" : "failed" }], total_entries: 1, next_cursor: null };
  });
  await controller.load();
  const checkbox = root.querySelector('input[type="checkbox"]');
  checkbox.checked = true;
  checkbox.dispatchEvent(new Event("change"));
  const replay = root.querySelector("#queue-replay");
  assert.equal(replay.disabled, false);
  replay.click();
  replay.click();
  await tick();
  assert.equal(calls.filter(([, options]) => options?.method === "POST").length, 1);
  assert.ok(root.querySelector("#queue-feedback").textContent.includes("replayed"));
  assert.ok(root.querySelector('input[type="checkbox"]').disabled);
  assert.ok(replay.disabled);
});

test("queue view shows partial replay errors without claiming success", async () => {
  const root = panel();
  const controller = mountQueuePanel(root, async (path, options) => options?.method === "POST"
    ? { results: [{ id: entry.id, status: "full" }] }
    : { items: [entry], total_entries: 1, next_cursor: null });
  await controller.load();
  root.querySelector("#queue-select-all").click();
  root.querySelector("#queue-replay").click();
  await tick();
  assert.equal(root.querySelector("#queue-feedback").textContent, "123-0: full");
});

test("queue pagination loads older entries and retry view is read-only", async () => {
  const root = panel();
  const controller = mountQueuePanel(root, async path => ({
    items: [{ ...entry, id: path.includes("cursor") ? "122-0" : "123-0" }],
    total_entries: 2, pending: 1, undelivered: 1,
    next_cursor: path.includes("cursor") ? null : "123-0",
  }));
  await controller.load();
  root.querySelector("#queue-more").click();
  await tick();
  assert.equal(root.querySelectorAll(".queue-entry").length, 2);
  const kind = root.querySelector("#queue-kind");
  kind.value = "retry";
  kind.dispatchEvent(new Event("change"));
  await tick();
  assert.ok(root.querySelector("#queue-replay").hidden);
  assert.equal(root.querySelectorAll('input[type="checkbox"]').length, 0);
});

test("failed queue loads show the error and keep replay disabled", async () => {
  const root = panel();
  const controller = mountQueuePanel(root, async () => { throw new Error("Redis unavailable"); });
  await controller.load();
  assert.ok(root.querySelector("#queue-status").textContent.includes("Redis unavailable"));
  assert.ok(root.querySelector("#queue-replay").disabled);
});

test("selection is capped at the API batch limit", async () => {
  const root = panel();
  const controller = mountQueuePanel(root, async () => ({
    items: Array.from({ length: 60 }, (_, i) => ({ ...entry, id: `${i + 1}-0` })),
    total_entries: 60, next_cursor: null,
  }));
  await controller.load();
  root.querySelector("#queue-select-all").click();
  assert.equal(root.querySelectorAll('input[type="checkbox"]:checked').length, 50);
  assert.ok(root.querySelector("#queue-replay").textContent.includes("50"));
});
