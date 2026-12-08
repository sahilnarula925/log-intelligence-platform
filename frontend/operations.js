/** Event and delivery-queue controls. All server-provided text uses text nodes. */
export async function apiRequest(path, options = {}) {
  const response = await fetch(`/api${path}`, options);
  if (!response.ok) {
    let message = `HTTP ${response.status}`;
    try {
      const body = await response.json();
      if (typeof body.detail === "string") message = body.detail;
    } catch { /* Preserve the HTTP status when a proxy returns non-JSON. */ }
    throw new Error(message);
  }
  return response.json();
}

export function loadEventDetails(result) {
  return apiRequest(`/events/${encodeURIComponent(result.id)}?${new URLSearchParams({ collection: result.collection })}`);
}

export function renderQueueEntry(item, queue, onSelect) {
  const row = document.createElement("li");
  row.className = "result queue-entry";
  const header = document.createElement("div");
  header.className = "result-header";
  if (queue === "dlq") {
    const label = document.createElement("label");
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.disabled = item.status === "replayed";
    checkbox.setAttribute("aria-label", `Select dead-letter entry ${item.id}`);
    checkbox.addEventListener("change", () => onSelect(item.id, checkbox));
    label.append(checkbox, document.createTextNode(" Select"));
    header.append(label);
  }
  const status = document.createElement("strong");
  status.textContent = `${item.status} · ${item.id}`;
  const attempts = document.createElement("span");
  attempts.textContent = `retry count: ${item.fields.retry_count || "0"}`;
  header.append(status, attempts);
  const message = document.createElement("p");
  message.className = "message";
  message.textContent = item.fields.message || "(missing message)";
  const error = document.createElement("p");
  error.className = "queue-error";
  error.textContent = item.fields.last_error || "Failure reason unavailable for this older entry.";
  const timing = document.createElement("p");
  const due = Number(item.fields.retry_after) * 1000;
  const validDue = Number.isFinite(due) && Math.abs(due) < 8.64e15;
  timing.textContent = item.replay_stream_id ? `Replayed into raw stream: ${item.replay_stream_id}`
    : item.fields.retry_after && validDue ? `Retry scheduled for: ${new Date(due).toISOString()}`
    : `Failed at: ${item.fields.failed_at || "unknown"}`;
  const details = document.createElement("details");
  const summary = document.createElement("summary");
  summary.textContent = "Stored event and failure metadata";
  const payload = document.createElement("pre");
  payload.textContent = JSON.stringify({ ...item.fields, raw: item.raw }, null, 2);
  details.append(summary, payload);
  row.append(header, message, error, timing, details);
  return row;
}

export function mountQueuePanel(root, request = apiRequest) {
  const kind = root.querySelector("#queue-kind");
  const refresh = root.querySelector("#queue-refresh");
  const replay = root.querySelector("#queue-replay");
  const more = root.querySelector("#queue-more");
  const selectAll = root.querySelector("#queue-select-all");
  const list = root.querySelector("#queue-results");
  const status = root.querySelector("#queue-status");
  const feedback = root.querySelector("#queue-feedback");
  let cursor = null;
  let generation = 0;
  let replaying = false;
  const selected = new Set();

  function update() {
    replay.hidden = kind.value !== "dlq";
    selectAll.hidden = kind.value !== "dlq";
    replay.disabled = replaying || !selected.size;
    replay.textContent = `Replay selected (${selected.size})`;
    refresh.disabled = replaying;
    kind.disabled = replaying;
    more.disabled = replaying;
    selectAll.disabled = replaying;
  }

  function select(id, checkbox) {
    if (replaying || (checkbox.checked && selected.size >= 50 && !selected.has(id))) {
      checkbox.checked = selected.has(id);
      return;
    }
    if (checkbox.checked) selected.add(id); else selected.delete(id);
    update();
  }

  async function load(reset = true) {
    const current = ++generation;
    const queue = kind.value;
    if (reset) {
      cursor = null;
      selected.clear();
      list.replaceChildren();
    }
    status.textContent = "Loading queue…";
    more.hidden = true;
    update();
    try {
      const data = await request(`/queues/${queue}?${new URLSearchParams(cursor ? { cursor } : {})}`);
      if (current !== generation) return;
      for (const item of data.items) list.append(renderQueueEntry(item, queue, select));
      cursor = data.next_cursor;
      more.hidden = !cursor;
      status.textContent = `${data.total_entries} historical entries` + (queue === "retry"
        ? ` · ${data.pending} pending · ${data.undelivered ?? "unknown"} undelivered. Retries run automatically.`
        : ". Select up to 50 failed entries to replay. Replayed entries remain as history.");
      if (!list.children.length) status.textContent += " Queue is empty.";
    } catch (error) {
      if (current === generation) status.textContent = `Could not load queue: ${error.message}`;
    }
  }

  replay.addEventListener("click", async () => {
    if (replaying || !selected.size) return;
    replaying = true;
    update();
    feedback.textContent = "Replaying selected entries…";
    try {
      const data = await request("/queues/dlq/replay", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ids: [...selected] }),
      });
      feedback.textContent = data.results.map(r => `${r.id}: ${r.status}${r.error ? ` (${r.error})` : ""}`).join(" · ");
      await load();
    } catch (error) {
      feedback.textContent = `Replay failed: ${error.message}. Refresh to check whether entries were accepted before retrying.`;
    } finally {
      replaying = false;
      update();
    }
  });
  selectAll.addEventListener("click", () => {
    for (const checkbox of list.querySelectorAll('input[type="checkbox"]:not(:disabled)')) {
      checkbox.checked = true;
      checkbox.dispatchEvent(new Event("change"));
    }
  });
  kind.addEventListener("change", () => { feedback.textContent = ""; load(); });
  refresh.addEventListener("click", () => load());
  more.addEventListener("click", () => load(false));
  update();
  return { load };
}
