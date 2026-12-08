import assert from "node:assert/strict";
import { test } from "node:test";
import { JSDOM } from "jsdom";
import { highlightTerms, renderResult } from "../render.js";

const dom = new JSDOM("<!doctype html><body></body>");
globalThis.document = dom.window.document;

function result(overrides = {}) {
  return {
    message: "Payment timeout in checkout",
    severity: "ERROR",
    service: "checkout",
    source: "webhook",
    timestamp: "2026-12-07T12:00:00Z",
    score: 0.032,
    ...overrides,
  };
}

test("HTML payloads in every log field stay literal text", () => {
  const attack = '<img src=x onerror="globalThis.injected=true"><script>alert(1)</script>';
  const item = renderResult(result({
    message: attack, service: attack, source: attack, timestamp: attack,
    severity: attack,
  }), "onerror");
  assert.equal(item.querySelectorAll("img, script, [onerror]").length, 0);
  assert.equal(item.querySelector(".message").textContent, attack);
  assert.equal(item.querySelector(".service").textContent, attack);
  assert.equal(item.querySelector(".badge.source").textContent, attack);
  assert.equal(item.querySelector(".timestamp").textContent, attack);
  assert.equal(item.querySelector(".badge").className, "badge");
  assert.equal(item.querySelector("mark").textContent, "onerror");
});

test("short queries cannot turn HTML into elements", () => {
  const item = renderResult(result({ message: "<svg onload=alert(1)>" }), "on");
  assert.equal(item.querySelectorAll("svg, mark").length, 0);
  assert.equal(item.querySelector(".message").textContent, "<svg onload=alert(1)>");
});

test("highlighting preserves text and matches case-insensitively", () => {
  const item = renderResult(result(), "payment TIMEOUT");
  assert.equal(item.querySelector(".message").textContent, "Payment timeout in checkout");
  assert.deepEqual([...item.querySelectorAll("mark")].map(el => el.textContent), ["Payment", "timeout"]);
  assert.equal(item.querySelector(".score").textContent, "0.0320");
});

test("query metacharacters are matched literally", () => {
  const box = document.createElement("div");
  box.append(highlightTerms("failed (a+b) [500] .*?", "(a+b) [500] .*?"));
  assert.deepEqual([...box.querySelectorAll("mark")].map(el => el.textContent), ["(a+b)", "[500]", ".*?"]);
  assert.equal(box.textContent, "failed (a+b) [500] .*?");
});
