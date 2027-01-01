"use strict";

const reduced = matchMedia("(prefers-reduced-motion: reduce)");

function animateFlow(edge) {
  const dot = edge.querySelector("i");
  if (!dot) return null;
  if (edge.classList.contains("self-edge") || edge.matches(".stopped, .wait")) {
    return dot.animate(
      [{opacity: 0.78, transform: "scale(1)"}, {opacity: 0, transform: "scale(3)"}],
      {duration: 650, easing: "ease-out"}
    );
  }
  const vertical = edge.classList.contains("down");
  const backwards = edge.classList.contains("prev");
  const cutShort = edge.classList.contains("lost");
  const finish = backwards ? "0%" : cutShort ? "78%" : "100%";
  if (vertical) {
    return dot.animate([
      {top: "0%", opacity: 0},
      {opacity: 1, offset: 0.14},
      {opacity: 1, offset: 0.84},
      {top: finish, opacity: 0}
    ], {duration: 740, easing: "ease-in-out"});
  }
  return dot.animate([
    {left: backwards ? "100%" : "0%", opacity: 0},
    {opacity: 1, offset: 0.14},
    {opacity: 1, offset: 0.84},
    {left: finish, opacity: 0}
  ], {duration: 770, easing: "ease-in-out"});
}

function illustrate(figure) {
  const events = [...figure.querySelectorAll(".steps li")];
  const stepButtons = events.map(event => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "step-btn";
    while (event.firstChild) btn.appendChild(event.firstChild);
    event.appendChild(btn);
    event.classList.add("enhanced");
    return btn;
  });
  const cells = [...figure.querySelectorAll("[data-start]")];
  const staticCells = cells.map(cell => cell.textContent);
  const edges = [...figure.querySelectorAll(".edge")];
  const nodes = [...figure.querySelectorAll(".node")];
  const foot = document.createElement("div");
  foot.className = "fig-foot";
  foot.setAttribute("role", "group");
  foot.setAttribute("aria-label", figure.getAttribute("aria-label") + " playback");
  const finalNarration = "Final state after all " + events.length + " steps.";
  foot.innerHTML = `
    <p class="narration"><span class="position">All steps</span> <span class="narration-text">${finalNarration}</span></p>
    <span class="sr" role="status" aria-atomic="true"></span>
    <div class="controls">
      <button type="button" class="play">Play</button>
      <button type="button" class="step">Step</button>
      <button type="button" class="restart">Restart</button>
    </div>`;
  const frame = figure.querySelector(".fig-frame");
  if (frame) frame.appendChild(foot);
  else figure.querySelector("figcaption").before(foot);
  const play = foot.querySelector(".play");
  const status = foot.querySelector("[role=status]");
  const position = foot.querySelector(".position");
  const narrationText = foot.querySelector(".narration-text");
  let count = null;
  let prePrintCount = undefined;
  let timer;
  let flight;
  let playing = false;

  const shown = () => (count ?? events.length) + (flight ? 1 : 0);

  // Keep component state values at the last completed event while the next flow travels.
  function render() {
    const n = count + (flight ? 1 : 0);
    const current = events[n - 1];
    for (const cell of cells) {
      cell.textContent = cell.dataset.start;
      cell.parentElement.classList.remove("arrived");
    }
    for (const edge of edges) {
      edge.classList.remove("current", "past", "future");
      edge.classList.add("future");
    }
    for (const node of nodes) {
      node.classList.remove("active");
      node.style.removeProperty("--tone");
    }
    events.forEach((event, i) => {
      const btn = stepButtons[i];
      const isFuture = i >= n;
      const isCurrent = event === current;
      event.classList.toggle("future", isFuture);
      if (isCurrent) btn.setAttribute("aria-current", "step");
      else btn.removeAttribute("aria-current");
      const edge = event.dataset.edge ? document.getElementById(event.dataset.edge) : null;
      if (edge) {
        edge.classList.toggle("future", isFuture);
        edge.classList.toggle("past", !isFuture && !isCurrent);
        edge.classList.toggle("current", isCurrent);
      }
      if (isCurrent && event.dataset.nodes) {
        const tone = getComputedStyle(event).getPropertyValue("--tone");
        for (const id of event.dataset.nodes.split(/\s+/)) {
          const node = document.getElementById(id);
          if (!node) continue;
          node.classList.add("active");
          node.style.setProperty("--tone", tone);
        }
      }
      if (event.dataset.cell && i < count) {
        const cell = document.getElementById(event.dataset.cell);
        cell.textContent = event.dataset.value;
        if (i === count - 1 && !flight) {
          cell.parentElement.classList.add("arrived");
          cell.parentElement.style.setProperty("--tone", getComputedStyle(event).getPropertyValue("--tone"));
        }
      }
      if (event.dataset.updates && i < count) {
        const tone = getComputedStyle(event).getPropertyValue("--tone");
        for (const pair of event.dataset.updates.split(",")) {
          const eq = pair.indexOf("=");
          if (eq === -1) continue;
          const cell = document.getElementById(pair.slice(0, eq).trim());
          if (!cell) continue;
          cell.textContent = pair.slice(eq + 1).trim();
          if (i === count - 1 && !flight) {
            cell.parentElement.classList.add("arrived");
            cell.parentElement.style.setProperty("--tone", tone);
          }
        }
      }
    });
    if (n === 0) {
      position.textContent = "Start";
      narrationText.textContent = "Initial values before step 1.";
    } else {
      const text = current.querySelector(".step-text").textContent.trim();
      position.textContent = n + " / " + events.length;
      narrationText.textContent = text;
    }
    play.textContent = playing ? "Pause" : count === events.length ? "Replay" : "Play";
    if (!flight) {
      if (current) {
        const text = current.querySelector(".step-text").textContent.trim();
        const route = current.querySelector(".step-route")?.textContent.replace(/\s+/g, " ").trim() ?? "";
        status.textContent = position.textContent + ". " + text + (route ? " " + route : "");
      } else {
        status.textContent = "Initial values before step 1.";
      }
    }
  }

  function pause() {
    playing = false;
    clearTimeout(timer);
    flight?.pause();
    if (count !== null) render();
  }

  function arrive() {
    flight = undefined;
    count++;
    if (count === events.length) playing = false;
    if (playing) timer = setTimeout(advance, reduced.matches ? 2100 : 1450);
    render();
  }

  function advance() {
    if (reduced.matches) return arrive();
    const event = events[count];
    const edge = event.dataset.edge ? document.getElementById(event.dataset.edge) : null;
    flight = edge ? animateFlow(edge) : null;
    if (!flight) return arrive();
    flight.onfinish = arrive;
    render();
  }

  function seek(n) {
    playing = false;
    clearTimeout(timer);
    if (flight) {
      flight.onfinish = null;
      flight.cancel();
      flight = undefined;
    }
    count = n;
    render();
  }

  function step() { seek(count === events.length ? 1 : (count ?? 0) + 1); }

  play.onclick = () => {
    if (playing) return pause();
    if (count === null || count === events.length) seek(0);
    playing = true;
    play.textContent = "Pause";
    if (flight) flight.play();
    else timer = setTimeout(advance, 400);
  };
  foot.querySelector(".step").onclick = step;
  foot.querySelector(".restart").onclick = () => seek(0);
  stepButtons.forEach((btn, i) => {
    btn.onclick = () => seek(i + 1);
  });
  foot.onkeydown = event => {
    if (event.metaKey || event.ctrlKey || event.altKey) return;
    switch (event.key) {
      case "ArrowLeft": seek(Math.max(shown() - 1, 0)); break;
      case "ArrowRight": step(); break;
      case "Home": seek(0); break;
      case "End": seek(events.length); break;
      default: return;
    }
    event.preventDefault();
  };
  reduced.addEventListener("change", () => {
    if (count !== null) seek(count);
  });
  document.addEventListener("visibilitychange", () => { if (document.hidden) pause(); });
  new IntersectionObserver(([entry]) => {
    if (!entry.isIntersecting && playing) pause();
  }).observe(figure);

  function restoreUntouched() {
    playing = false;
    clearTimeout(timer);
    if (flight) {
      flight.onfinish = null;
      flight.cancel();
      flight = undefined;
    }
    count = null;
    position.textContent = "All steps";
    narrationText.textContent = finalNarration;
    play.textContent = "Play";
    status.textContent = "";
    cells.forEach((cell, i) => {
      cell.textContent = staticCells[i];
      cell.parentElement.classList.remove("arrived");
      cell.parentElement.style.removeProperty("--tone");
    });
    for (const edge of edges) edge.classList.remove("current", "past", "future");
    for (const node of nodes) {
      node.classList.remove("active");
      node.style.removeProperty("--tone");
    }
    events.forEach((event, i) => {
      event.classList.remove("future");
      stepButtons[i].removeAttribute("aria-current");
    });
  }

  window.addEventListener("beforeprint", () => {
    if (prePrintCount === undefined) prePrintCount = count;
    seek(events.length);
  });
  window.addEventListener("afterprint", () => {
    if (prePrintCount === undefined) return;
    const restore = prePrintCount;
    prePrintCount = undefined;
    if (restore === null) restoreUntouched();
    else seek(restore);
  });
}

document.querySelectorAll("article figure[data-story]").forEach(illustrate);
