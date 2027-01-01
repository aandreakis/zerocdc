// Offline regression check. Talk to a fresh Chromium profile through pipes only.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";

mkdirSync(".tools", {recursive: true});
const profile = mkdtempSync(".tools/article-");
const browser = spawn(process.env.CHROMIUM || "chromium", [
  "--headless", "--disable-gpu", "--disable-background-networking", "--disable-sync",
  "--disable-component-update", "--no-first-run", "--no-default-browser-check",
  "--remote-debugging-pipe", "--hide-scrollbars", "--host-resolver-rules=MAP * ~NOTFOUND",
  "--user-data-dir=" + path.resolve(profile), "about:blank"
], { stdio: ["ignore", "ignore", "inherit", "pipe", "pipe"] });

const pending = new Map();
const errors = [];
let sequence = 0, buffer = "", sessionId;
const deadline = setTimeout(() => {
  console.error("Timed out waiting for the article");
  process.exitCode = 1;
  browser.kill();
}, 105000);
browser.on("error", error => { console.error(error); process.exitCode = 1; });
browser.on("close", code => {
  clearTimeout(deadline);
  rmSync(profile, { recursive: true, force: true, maxRetries: 3 });
  if (code !== 0 || pending.size) process.exitCode = 1;
});
browser.stdio[4].setEncoding("utf8").on("data", data => {
  buffer += data;
  for (let offset; (offset = buffer.indexOf("\0")) !== -1;) {
    const msg = JSON.parse(buffer.slice(0, offset));
    buffer = buffer.slice(offset + 1);
    if (msg.method === "Runtime.exceptionThrown" || msg.method === "Log.entryAdded") errors.push(msg.params);
    if (msg.method === "Network.requestWillBeSent" && /^https?:/.test(msg.params.request.url)) {
      errors.push(msg.params.request.url);
    }
    if (!msg.id) continue;
    const {resolve, reject} = pending.get(msg.id);
    pending.delete(msg.id);
    if (msg.error) reject(Error(msg.error.message));
    else resolve(msg.result);
  }
});

function call(method, params = {}) {
  return new Promise((resolve, reject) => {
    const id = ++sequence;
    pending.set(id, {resolve, reject});
    browser.stdio[3].write(JSON.stringify({id, method, params, sessionId}) + "\0");
  });
}

async function evaluate(fn, ...args) {
  const expression = "(" + fn.toString() + ")(..." + JSON.stringify(args) + ")";
  const {result, exceptionDetails} = await call("Runtime.evaluate", {
    expression, returnByValue: true, awaitPromise: true
  });
  if (exceptionDetails) throw Error(exceptionDetails.exception?.description || exceptionDetails.text);
  return result.value;
}

async function viewport(width) {
  await call("Emulation.setDeviceMetricsOverride", {width, height: 860, deviceScaleFactor: 1, mobile: width < 550});
  await evaluate(() => new Promise(done => requestAnimationFrame(() => done(true))));
}

async function media(color, motion) {
  await call("Emulation.setEmulatedMedia", {features: [
    {name: "prefers-reduced-motion", value: motion},
    {name: "prefers-color-scheme", value: color}
  ]});
}

async function until(test, description, timeout = 6000) {
  const end = Date.now() + timeout;
  do {
    if (await test()) return;
    await sleep(100);
  } while (Date.now() < end);
  throw Error("Timed out waiting for " + description);
}

const stories = {fanout: 8, repair: 8};
const cdcTerms = [
  "Log-based CDC", "Debezium", "ZeroCDC", "no source-log access",
  "log stream", "PK pages", "local SQLite", "Derived Sinks",
  "recovery log stays internal"
];

function checkCleanStructure() {
  const forbidden = document.querySelectorAll(
    "table, aside, .callout, .contract-box, .v2-bench-card, .heading, .cdc-badge, .cdc-meta"
  );
  if (forbidden.length !== 0) {
    throw Error("found forbidden structural elements: " + [...forbidden].map(el => el.tagName + "." + el.className).join(", "));
  }
}

function checkCdc(expectedTerms) {
  const cdc = document.getElementById("cdc");
  if (!cdc) throw Error("missing #cdc comparison diagram");
  if (cdc.querySelector("button, .play, .controls, .fig-foot")) throw Error("#cdc should be static without playback controls");
  if (cdc.querySelector(".lifelines, .sequence")) throw Error("#cdc must not use lifeline sequence markup");
  if (cdc.querySelectorAll(".cdc-track").length !== 2) throw Error("#cdc must have exactly 2 tracks");
  const text = cdc.textContent;
  for (const term of expectedTerms) {
    if (!text.includes(term)) throw Error("#cdc missing label: " + term);
  }
  const cdcStream = cdc.querySelector(".edge.stream.next");
  if (!cdcStream) throw Error("#cdc log tail connector must use .edge.stream.next (not .wait pause bars)");
  if (cdc.querySelector(".edge.wait")) throw Error("#cdc must not use .edge.wait pause bars on log tail connector");
  for (const e of cdc.querySelectorAll(".node, .cdc-track, .fig-frame")) {
    if (e.scrollWidth > e.clientWidth + 1) {
      throw Error("#cdc overflow " + e.outerHTML.slice(0, 90));
    }
  }
  for (const track of cdc.querySelectorAll(".cdc-track")) {
    const rects = [...track.querySelectorAll(".node")].map(el => el.getBoundingClientRect());
    for (let i = 0; i < rects.length; ++i) {
      for (let j = i + 1; j < rects.length; ++j) {
        const a = rects[i], b = rects[j];
        const overlapX = Math.min(a.right, b.right) - Math.max(a.left, b.left);
        const overlapY = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
        if (overlapX > 1 && overlapY > 1) {
          throw Error("#cdc overlapping component nodes " + i + " and " + j);
        }
      }
    }
  }
  if (window.innerWidth <= 756) {
    const track = cdc.querySelector(".cdc-flow .edge.next .edge-track");
    if (!track || track.clientHeight <= track.clientWidth) {
      throw Error("#cdc mobile connector track is not vertical");
    }
  }
  if (window.innerWidth >= 757) {
    for (const label of cdc.querySelectorAll(".edge-label")) {
      if (label.scrollWidth > label.clientWidth + 1) {
        throw Error("#cdc truncated edge label: " + label.textContent);
      }
    }
  }
}

function checkCompare() {
  const cmp = document.getElementById("compare");
  if (!cmp) throw Error("missing #compare summary table");
  if (cmp.querySelector("table")) throw Error("#compare must not use <table> markup");
  if (document.getElementById("dblog-compare")) throw Error("#dblog-compare must be removed");
  const rows = [...cmp.querySelectorAll(".cmp-row:not(.cmp-head)")];
  if (rows.length !== 5) throw Error("#compare expected 5 data rows, got " + rows.length);
  const text = cmp.textContent;
  for (const term of ["Read-only access", "Current state", "Online chunks", "In-place repair", "Chunk scan + reads", "Needs backfill", "No extra reads"]) {
    if (!text.includes(term)) throw Error("#compare missing label: " + term);
  }
  for (const banned of ["+ deletes", "ordered PK"]) {
    if (text.includes(banned)) throw Error("#compare must not contain: " + banned);
  }
  for (const e of cmp.querySelectorAll(".fig-frame, .cmp-table, .cmp-row, .cmp-name, .cmp-cell, .cmp-chip")) {
    if (e.scrollWidth > e.clientWidth + 1) {
      throw Error("#compare overflow at " + window.innerWidth + "px: " + e.outerHTML.slice(0, 100));
    }
  }
  if (window.innerWidth > 900) {
    for (const el of cmp.querySelectorAll(".cmp-head > div, .cmp-name strong, .cmp-chip")) {
      const range = document.createRange();
      range.selectNodeContents(el);
      const rects = range.getClientRects();
      if (rects.length !== 1 || el.clientHeight > 26) {
        throw Error("#compare wrapped at " + window.innerWidth + "px: '" + el.textContent.trim() + "' (rects=" + rects.length + ", h=" + el.clientHeight + ")");
      }
    }
  }
}

function checkPerf() {
  const hintPath = document.getElementById("hint-path");
  if (!hintPath) throw Error("missing #hint-path figure");
  for (const e of hintPath.querySelectorAll(".fig-frame, .node, .rb-regime, .cmp-chip")) {
    if (e.scrollWidth > e.clientWidth + 1) {
      throw Error("#hint-path overflow at " + window.innerWidth + "px: " + e.outerHTML.slice(0, 100));
    }
  }
  const perf = document.getElementById("perf");
  if (!perf) throw Error("missing #perf figure");
  for (const e of perf.querySelectorAll(".fig-frame, .perf-panel, .perf-row")) {
    if (e.scrollWidth > e.clientWidth + 1) {
      throw Error("#perf overflow at " + window.innerWidth + "px: " + e.outerHTML.slice(0, 100));
    }
  }
  const perf1k = document.getElementById("perf-1k");
  if (!perf1k) throw Error("missing #perf-1k figure");
  if (perf1k.querySelector("table")) throw Error("#perf-1k must not use <table> markup");
  const rows = [...perf1k.querySelectorAll(".num-row:not(.num-head)")];
  if (rows.length !== 3) throw Error("#perf-1k expected 3 data rows, got " + rows.length);
  for (const term of ["999.8", "15.1%", "296 ms (218/s)"]) {
    if (!perf1k.textContent.includes(term)) throw Error("#perf-1k missing label: " + term);
  }
  for (const e of perf1k.querySelectorAll(".fig-frame, .num-table, .num-row, .num-name, .num-cell")) {
    if (e.scrollWidth > e.clientWidth + 1) {
      throw Error("#perf-1k overflow at " + window.innerWidth + "px: " + e.outerHTML.slice(0, 100));
    }
  }
}

function checkToneColors() {
  const probe = (selector, prop) => {
    const el = document.querySelector(selector);
    if (!el) throw Error("missing semantic probe " + selector);
    const probeEl = document.createElement("span");
    probeEl.style.color = "var(" + prop + ")";
    document.body.appendChild(probeEl);
    const expected = getComputedStyle(probeEl).color;
    probeEl.remove();
    const actual = getComputedStyle(el).color;
    if (actual !== expected) {
      throw Error(selector + " expected " + prop + " (" + expected + ") got " + actual);
    }
  };
  probe(".edge.read:not(.future)", "--blue");
  probe(".edge.ok:not(.future)", "--accent");
  probe(".edge.wait:not(.future)", "--amber");
  probe(".edge.bad:not(.future)", "--red");
}

function checkContrast() {
  const parseColorAlpha = str => {
    const rgb = str.match(/rgba?\((\d+),\s*(\d+),\s*(\d+)(?:,\s*([\d.]+))?\)/);
    if (rgb) return [+rgb[1], +rgb[2], +rgb[3], rgb[4] === undefined ? 1 : +rgb[4]];
    const srgb = str.match(/color\(srgb\s+([\d.eE+-]+)\s+([\d.eE+-]+)\s+([\d.eE+-]+)(?:\s*\/\s*([\d.eE+-]+))?\)/);
    if (srgb) return [+srgb[1] * 255, +srgb[2] * 255, +srgb[3] * 255, srgb[4] === undefined ? 1 : +srgb[4]];
    throw Error("unparsed color: " + str);
  };
  const parseColor = str => parseColorAlpha(str).slice(0, 3);
  const lum = ([r, g, b]) => {
    const f = c => {
      c /= 255;
      return c <= 0.03928 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
    };
    return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
  };
  const ratio = (a, b) => {
    const l1 = lum(a), l2 = lum(b);
    return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
  };
  const sampleBg = prop => {
    const probe = document.createElement("span");
    probe.style.backgroundColor = "var(" + prop + ")";
    document.body.appendChild(probe);
    const rgb = parseColor(getComputedStyle(probe).backgroundColor);
    probe.remove();
    return rgb;
  };
  const panelBg = sampleBg("--panel");
  const paperBg = sampleBg("--paper");

  const fanout = document.getElementById("fanout");
  fanout.querySelector(".restart").click();
  for (const [sel, bg] of [
    [".edge.future .edge-label", panelBg],
    [".fig-foot .position", panelBg],
    [".fig-foot .narration-text", panelBg],
    ["figcaption", paperBg]
  ]) {
    const el = fanout.querySelector(sel);
    if (!el) throw Error("missing contrast element " + sel);
    const edgeOpacity = el.closest(".edge") ? parseFloat(getComputedStyle(el.closest(".edge")).opacity) : 1;
    if (edgeOpacity < 0.99) throw Error("text container faded below 1: " + sel + " (" + edgeOpacity + ")");
    const parsed = parseColor(getComputedStyle(el).color);
    const c = ratio(parsed, bg);
    if (c < 4.5) throw Error("contrast below 4.5:1 for " + sel + " (" + c.toFixed(2) + ":1)");
  }
  const btns = fanout.querySelectorAll(".steps li .step-btn");
  btns[btns.length - 1].click();

  const surfaceBg = sampleBg("--surface");
  const cmpFigs = [...document.querySelectorAll(".cmp-fig")];
  if (cmpFigs.length !== 1) throw Error("expected 1 .cmp-fig table for contrast check, got " + cmpFigs.length);
  for (const chip of document.querySelectorAll(".cmp-fig .cmp-chip, #hint-path .cmp-chip")) {
    const cs = getComputedStyle(chip);
    const fg = parseColor(cs.color);
    const bgRaw = parseColorAlpha(cs.backgroundColor);
    const base = chip.closest(".rb-regime") ? surfaceBg : panelBg;
    const bg = bgRaw.map((v, i) => v * bgRaw[3] + base[i] * (1 - bgRaw[3])).slice(0, 3);
    const c = ratio(fg, bg);
    if (c < 4.5) throw Error("contrast below 4.5:1 for .cmp-chip '" + chip.textContent.trim() + "' (" + c.toFixed(2) + ":1)");
  }
  const numCells = [...document.querySelectorAll("#perf-1k .num-row > *")];
  if (numCells.length === 0) throw Error("missing #perf-1k cells for contrast check");
  for (const cell of numCells) {
    const fg = parseColor(getComputedStyle(cell).color);
    const c = ratio(fg, panelBg);
    if (c < 4.5) throw Error("contrast below 4.5:1 for #perf-1k cell '" + cell.textContent.trim() + "' (" + c.toFixed(2) + ":1)");
  }
}

// Check intermediate cell values, .fig-foot narration, zero overlap, and zero layout shift.
function study(id, size) {
  const root = document.getElementById(id);
  const find = selector => root.querySelector(selector);
  const check = (ok, reason) => { if (!ok) throw Error(id + " " + reason); };
  const expect = (key, value) => check(find("#" + id + "-" + key).textContent === value, key + " expected " + value);
  check(!find(".lifelines, .sequence"), "must not use lifeline sequence markup");
  check(Boolean(find(".fig-foot .narration .position")), "missing .fig-foot narration position");
  check(Boolean(find(".fig-foot .narration .narration-text")), "missing .fig-foot narration text");
  check(find(".steps").classList.contains("sr-only"), ".steps must use .sr-only for /dblog presentation");
  const nodeRects = [...root.querySelectorAll(".node")].map(el => el.getBoundingClientRect());
  for (let i = 0; i < nodeRects.length; ++i) {
    for (let j = i + 1; j < nodeRects.length; ++j) {
      const a = nodeRects[i], b = nodeRects[j];
      const overlapX = Math.min(a.right, b.right) - Math.max(a.left, b.left);
      const overlapY = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
      check(!(overlapX > 1 && overlapY > 1), "overlapping component nodes " + i + " and " + j);
    }
  }
  const initial = [...root.querySelectorAll(".item")].map(e => e.textContent);
  const height = root.clientHeight;
  find(".restart").click();
  for (let i = 0; i <= size; ++i) {
    if (i > 0) find(".step").click();
    const expectedPos = i === 0 ? "Start" : i + " / " + size;
    check(find(".position").textContent === expectedPos, "position at step " + i + ": " + find(".position").textContent);
    const narration = find(".narration-text").textContent.trim();
    if (i === 0) {
      check(narration === "Initial values before step 1.", "unexpected start narration: " + narration);
    } else {
      const stepEl = root.querySelectorAll(".steps li .step-btn")[i - 1];
      const expectedText = stepEl.querySelector(".step-text").textContent.trim();
      check(narration === expectedText, "narration mismatch at step " + i + ": " + narration);
      check(find("[aria-current=step]") === stepEl, "out of order");
      const li = stepEl.parentElement;
      if (li.dataset.edge) {
        const edge = document.getElementById(li.dataset.edge);
        check(edge && edge.classList.contains("current"), "active edge missing at step " + i);
      }
    }
    if (id === "repair" && i === 8) {
      const liveText = find("[role=status]").textContent;
      check(liveText.includes("delete 999"), "repair step 8 live status missing delete 999: " + liveText);
    }
    check(root.getAnimations({subtree: true}).length === 0, "unexpected motion");
    check(root.clientHeight === height, "layout shifted at step " + i + " at " + window.innerWidth + "px (" + height + " -> " + root.clientHeight + ")");
    for (const e of root.querySelectorAll(".node, .item, .fig-foot, .controls, .diagram, .fig-frame")) {
      check(e.scrollWidth <= e.clientWidth + 1, "overflow " + e.outerHTML.slice(0, 90));
    }
    if (window.innerWidth >= 757) {
      for (const label of root.querySelectorAll(".edge-label")) {
        check(label.scrollWidth <= label.clientWidth + 1, "truncated edge label: " + label.textContent);
      }
      for (const heading of root.querySelectorAll(".node-titles strong")) {
        check(heading.scrollWidth <= heading.clientWidth + 1, "truncated node heading at " + window.innerWidth + "px: " + heading.textContent);
      }
    }
    if (id === "fanout") {
      expect("2-7", i < 5 ? "shipped" : "delivered");
      expect("3-7", i < 7 ? "absent" : "delivered");
      expect("3-3", i < 8 ? "absent" : "paid");
      expect("q-search", i < 3 ? "idle" : i < 5 ? "7 queued" : "cleared");
      expect("q-rep", i === 0 ? "idle" : i < 3 ? "seeding" : i === 3 ? "7 queued" : i < 6 ? "7 blocked" : i === 6 ? "3+7 pend." : i === 7 ? "3 queued" : "cleared");
    } else if (id === "repair") {
      expect("2-7", i && i < 5 ? "shipped" : "delivered");
      expect("1-999", i < 6 ? "unseen" : i === 6 ? "check" : "absent");
      expect("2-999", i < 8 ? "paid" : "absent");
    }
  }
  check(find(".play").textContent === "Replay", "replay");
  check([...root.querySelectorAll(".item")].every((e, i) => e.textContent === initial[i]), "static state differs");
}

async function play(id, size) {
  await evaluate(id => {
    const root = document.getElementById(id);
    root.scrollIntoView({block: "center", behavior: "instant"});
    root.querySelector(".restart").click();
    root.querySelector(".play").focus({preventScroll: true});
  }, id);
  const label = () => evaluate(() => document.activeElement.textContent);
  const press = async key => {
    for (const type of ["keyDown", "keyUp"]) await call("Input.dispatchKeyEvent", {
      type, key, code: key, windowsVirtualKeyCode: key === "Enter" ? 13 : 0,
      text: type === "keyDown" && key === "Enter" ? "\r" : ""
    });
  };
  for (const [key, expected] of [["End", size + " / " + size], ["ArrowLeft", (size - 1) + " / " + size], ["ArrowRight", size + " / " + size], ["Home", "Start"]]) {
    await press(key);
    assert.equal(await evaluate(() => document.activeElement.closest(".fig-foot").querySelector(".position").textContent),
      expected);
  }
  await press("Enter");
  assert.equal(await label(), "Pause");
  if (id === "fanout") {
    const state = () => evaluate(() => document.getAnimations()[0]?.playState);
    await until(async () => (await state()) === "running", "motion onset");
    await press("Enter");
    await sleep(1000);
    assert.equal(await state(), "paused");
    assert.equal(await label(), "Play");
    await press("Enter");
  }
  await until(async () => (await label()) === "Replay", id + " playback", 22500);
  assert.equal(await evaluate(id => document.querySelector("#" + id + " .position").textContent, id), size + " / " + size);
}

async function checkStepButtonsAndPrint() {
  const press = async key => {
    for (const type of ["keyDown", "keyUp"]) await call("Input.dispatchKeyEvent", {
      type, key, code: key, windowsVirtualKeyCode: key === "Enter" ? 13 : 0,
      text: type === "keyDown" && key === "Enter" ? "\r" : ""
    });
  };
  // Keyboard activation of native .step-btn inside #repair
  await evaluate(() => {
    const root = document.getElementById("repair");
    root.scrollIntoView({block: "center", behavior: "instant"});
    root.querySelector(".restart").click();
    root.querySelectorAll(".steps li .step-btn")[7].focus({preventScroll: true});
  });
  await press("Enter");
  const stepCheck = await evaluate(() => {
    const root = document.getElementById("repair");
    return {
      pos: root.querySelector(".position").textContent,
      status: root.querySelector("[role=status]").textContent,
      isCurrent: root.querySelectorAll(".steps li .step-btn")[7].getAttribute("aria-current")
    };
  });
  assert.equal(stepCheck.pos, "8 / 8");
  assert.equal(stepCheck.isCurrent, "step");
  assert.ok(stepCheck.status.includes("delete 999"), "status missing delete 999: " + stepCheck.status);

  // Mid-flight pause ArrowLeft on #fanout (3 -> start 4 -> pause -> ArrowLeft -> 3, not 2)
  await evaluate(() => {
    const root = document.getElementById("fanout");
    root.scrollIntoView({block: "center", behavior: "instant"});
    root.querySelector(".restart").click();
    root.querySelectorAll(".steps li .step-btn")[2].click();
    root.querySelector(".play").focus({preventScroll: true});
  });
  await press("Enter");
  await until(() => evaluate(() => document.getElementById("fanout").getAnimations({subtree: true})[0]?.playState === "running"),
    "fanout step 4 animation onset");
  await press("Enter");
  const beforeLeft = await evaluate(() => document.querySelector("#fanout .position").textContent);
  assert.equal(beforeLeft, "4 / 8");
  await press("ArrowLeft");
  const afterLeft = await evaluate(() => document.querySelector("#fanout .position").textContent);
  assert.equal(afterLeft, "3 / 8");

  // beforeprint / afterprint mid-step restore
  const printRestore = await evaluate(() => {
    const root = document.getElementById("repair");
    root.querySelector(".restart").click();
    root.querySelectorAll(".steps li .step-btn")[1].click();
    const start = root.querySelector(".position").textContent;
    window.dispatchEvent(new Event("beforeprint"));
    const printing = root.querySelector(".position").textContent;
    window.dispatchEvent(new Event("afterprint"));
    const restored = root.querySelector(".position").textContent;
    return {start, printing, restored};
  });
  assert.deepEqual(printRestore, {start: "2 / 8", printing: "8 / 8", restored: "2 / 8"});
}

async function noScript() {
  await call("Emulation.setScriptExecutionDisabled", {value: true});
  await call("Page.reload");
  await until(async () => {
    const {root} = await call("DOM.getDocument");
    const select = async selector => (await call("DOM.querySelectorAll", {nodeId: root.nodeId, selector})).nodeIds;
    if ((await select("figure figcaption")).length !== 7) return false;
    if ((await select("button")).length > 0) return false;
    assert.equal((await select("figure .steps li")).length, 16);
    assert.equal((await select("#cdc .cdc-track")).length, 2);
    assert.equal((await select("#perf-1k .num-row:not(.num-head)")).length, 3);
    assert.equal((await select("#compare .cmp-row:not(.cmp-head)")).length, 5);
    assert.equal((await select("#dblog-compare")).length, 0);
    assert.equal((await select("table, aside, .callout, .contract-box, .v2-bench-card, .heading")).length, 0);
    assert.equal((await select(".lifelines, .sequence")).length, 0);
    for (const [id, text] of Object.entries({"fanout-3-3":"paid",
        "fanout-q-search":"cleared", "fanout-q-rep":"cleared",
        "repair-2-999":"absent"})) {
      const [nodeId] = await select("#" + id);
      const {outerHTML} = await call("DOM.getOuterHTML", {nodeId});
      assert.ok(outerHTML.endsWith(">" + text + "</span>"));
    }
    return true;
  }, "complete diagrams with scripting disabled");
}

async function examine() {
  const {targetInfos} = await call("Target.getTargets");
  const {targetId} = targetInfos.find(t => t.type === "page");
  ({sessionId} = await call("Target.attachToTarget", {targetId, flatten: true}));
  for (const domain of ["Page","Runtime","Network","Log","DOM"]) await call(domain + ".enable");
  await viewport(375);
  await media("light", "reduce");
  await call("Page.navigate", {url: pathToFileURL(path.resolve("blog/index.html")).href});
  await until(() => evaluate(() => document.readyState === "complete" && document.querySelectorAll(".play").length === 2),
    "diagrams to load");
  await evaluate(checkCleanStructure);
  assert.equal(await evaluate(async () => {
    await document.fonts.ready;
    return [...document.fonts].filter(font => font.status === "loaded").length;
  }), 3);
  // Regression: beforeprint/afterprint on an untouched scene must restore All steps, narration, and Play
  const untouchedPrint = await evaluate(() => {
    const root = document.getElementById("fanout");
    const before = {
      pos: root.querySelector(".position").textContent,
      narration: root.querySelector(".narration-text").textContent,
      play: root.querySelector(".play").textContent,
      qSearch: root.querySelector("#fanout-q-search").textContent
    };
    window.dispatchEvent(new Event("beforeprint"));
    const during = {
      pos: root.querySelector(".position").textContent,
      play: root.querySelector(".play").textContent
    };
    window.dispatchEvent(new Event("afterprint"));
    const after = {
      pos: root.querySelector(".position").textContent,
      narration: root.querySelector(".narration-text").textContent,
      play: root.querySelector(".play").textContent,
      qSearch: root.querySelector("#fanout-q-search").textContent
    };
    return {before, during, after};
  });
  assert.deepEqual(untouchedPrint.before, {
    pos: "All steps",
    narration: "Final state after all 8 steps.",
    play: "Play",
    qSearch: "cleared"
  });
  assert.deepEqual(untouchedPrint.during, {pos: "8 / 8", play: "Replay"});
  assert.deepEqual(untouchedPrint.after, untouchedPrint.before);
  const widths = [320, 360, 375, 390, 430, 565, 566, 756, 757, 768, 880, 881, 940, 960, 961, 1024, 1300, 1600];
  for (const [index, width] of widths.entries()) {
    await media(index % 2 ? "dark" : "light", "reduce");
    await viewport(width);
    assert.equal(await evaluate(() => document.documentElement.scrollWidth), width, "horizontal overflow at " + width);
    await evaluate(checkCleanStructure);
    await evaluate(checkToneColors);
    if (width === 375 || width === 1300) await evaluate(checkContrast);
    await evaluate(checkCdc, cdcTerms);
    await evaluate(checkPerf);
    await evaluate(checkCompare);
    for (const [id, size] of Object.entries(stories)) await evaluate(study, id, size);
  }
  await media("light", "reduce");
  await viewport(1300);
  await evaluate(checkContrast);
  await viewport(320);
  await evaluate(() => {
    const button = document.querySelector("#fanout .play");
    button.scrollIntoView({block: "center"});
    button.click();
  });
  await sleep(700);
  assert.equal(await evaluate(() => document.getAnimations().length), 0);
  assert.equal(await evaluate(() => document.querySelector("#fanout .position").textContent), "1 / 8");
  await evaluate(() => document.querySelector("#fanout .play").click());
  await media("dark", "no-preference");
  await viewport(1300);
  await checkStepButtonsAndPrint();
  for (const [id, size] of Object.entries(stories)) {
    await viewport(id === "fanout" ? 1300 : 375);
    await play(id, size);
  }
  await noScript();
  assert.deepEqual(errors, []);
  console.log("Article passed", widths.length, "widths, both themes, contrast, zero tables/callouts/headings, #cdc comparison, untouched print restore, step buttons, mid-flight ArrowLeft, print restore, two /dblog-style playbacks, pause, keyboard, reduced motion and static diagrams");
}

try {
  await examine();
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  sessionId = undefined;
  await call("Browser.close");
}
