// Run the dashboard's stream callbacks against an in-memory document.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

class Element {
  constructor(tag) {
    this.tag = tag;
    this.dataset = {};
    this.children = [];
  }
  append(...children) {
    for (const child of children) {
      child.parent = this;
      this.children.push(child);
    }
  }
  appendChild(child) { this.append(child); }
  replaceChildren() { this.children = []; }
  closest(tag) { return this.tag === tag ? this : this.parent.closest(tag); }
  querySelectorAll(selector) {
    const matches = this.tag === selector ||
      (selector === "details[open]" && this.tag === "details" && this.open);
    return this.children.flatMap(child => child.querySelectorAll(selector)).concat(matches ? [this] : []);
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0]; }
}

let source;
let now = 10000;
const timers = [];
const elements = new Map();
const document = {
  createElement: tag => new Element(tag),
  querySelector: () => null,
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, new Element(id));
    return elements.get(id);
  },
};
class EventSource {
  static OPEN = 1;
  constructor() {
    this.readyState = EventSource.OPEN;
    source = this;
  }
}
class Clock extends Date {
  static now() { return now; }
}
vm.runInNewContext(fs.readFileSync(__dirname + "/../internal/dashboard/static/app.js", "utf8"), {
  document, EventSource, Date: Clock, console,
  window: { addEventListener() {} },
  ResizeObserver: class { observe() {} },
  setInterval: fn => timers.push(fn),
  fetch: () => new Promise(() => {}),
});

const frame = {
  summary: { total_lag: 0, lag_available: false },
  drift: [{ drift_time: "2026-12-18T01:00:00Z", field_path: "extra", drift_kind: "new_field" }],
  dlq: [{ topic: "test.raw", partition: 1, offset: 42 }],
};
const send = () => source.onmessage({ data: JSON.stringify(frame) });
source.onopen();
send();
assert.equal(elements.get("kpi-lag").textContent, "—");
const bodies = ["drift-body", "dlq-body"].map(id => elements.get(id));
for (const body of bodies) body.querySelector("details").open = true;
now += 7000;
timers.forEach(fn => fn());
assert.equal(elements.get("conn-label").textContent, "stale");
frame.summary.lag_available = true;
frame.dlq.unshift({ ...frame.dlq[0], offset: 43 });
send();
assert.equal(elements.get("conn-label").textContent, "live");
assert.equal(elements.get("kpi-lag").textContent, "0");
for (const body of bodies) assert.equal(body.querySelectorAll("details[open]").length, 1);
assert.equal(bodies[1].querySelector("details").open, false);
