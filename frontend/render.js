/** Render untrusted log fields as text, including search highlights. */
export function highlightTerms(text, query) {
  const fragment = document.createDocumentFragment();
  const words = query.split(/\s+/).filter(word => word.length > 2);
  if (!words.length) {
    fragment.append(document.createTextNode(text));
    return fragment;
  }
  const pattern = new RegExp(words.map(word =>
    word.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
  ).join("|"), "gi");
  let cursor = 0;
  for (const match of text.matchAll(pattern)) {
    fragment.append(document.createTextNode(text.slice(cursor, match.index)));
    const mark = document.createElement("mark");
    mark.textContent = match[0];
    fragment.append(mark);
    cursor = match.index + match[0].length;
  }
  fragment.append(document.createTextNode(text.slice(cursor)));
  return fragment;
}

export function renderResult(result, query, { loadDetails } = {}) {
  const item = document.createElement("li");
  item.className = "result";
  const header = document.createElement("div");
  header.className = "result-header";
  const severity = String(result.severity ?? "");
  const severityClass = ["INFO", "WARN", "ERROR", "DEBUG"].includes(severity)
    ? `badge ${severity}` : "badge";
  const fields = [
    [severityClass, severity],
    ["badge source", result.source || "unknown"],
    ["timestamp", result.timestamp],
    ["service", result.service],
  ];
  if (Number.isFinite(Number(result.score))) fields.push(["score", Number(result.score).toFixed(4)]);
  for (const [className, value] of fields) {
    const span = document.createElement("span");
    span.className = className;
    span.textContent = String(value ?? "");
    header.append(span);
  }
  const message = document.createElement("div");
  message.className = "message";
  message.append(highlightTerms(String(result.message ?? ""), query));
  item.append(header, message);
  if (loadDetails && result.id && result.collection) {
    const details = document.createElement("details");
    const summary = document.createElement("summary");
    summary.textContent = "Event details and surrounding logs";
    const body = document.createElement("div");
    details.append(summary, body);
    let loaded = false;
    let loading = false;
    let wasOpen = false;
    details.addEventListener("toggle", async () => {
      if (details.open === wasOpen) return;
      wasOpen = details.open;
      if (!details.open || loaded || loading) return;
      loading = true;
      body.textContent = "Loading event…";
      try {
        body.replaceChildren(renderEventDetails(await loadDetails(result)));
        loaded = true;
      } catch (error) {
        body.textContent = `Could not load event: ${error.message}. Close and reopen to retry.`;
      } finally {
        loading = false;
      }
    });
    item.append(details);
  }
  return item;
}

export function renderEventDetails(data) {
  const section = document.createElement("section");
  const metadata = document.createElement("pre");
  const { raw, ...fields } = data.event;
  metadata.textContent = JSON.stringify(fields, null, 2);
  const heading = document.createElement("h3");
  heading.textContent = "Raw JSON";
  const payload = document.createElement("pre");
  payload.textContent = raw == null
    ? "Raw payload was not retained for this older event. Re-ingest it to store the original JSON."
    : JSON.stringify(raw, null, 2);
  const contextHeading = document.createElement("h3");
  contextHeading.textContent = `Surrounding logs · same service and source · ±${data.window_seconds} seconds`;
  const list = document.createElement("ul");
  list.className = "results context-results";
  for (const event of [...data.before, data.event, ...data.after]) {
    const row = renderResult(event, "");
    if (event.id === data.event.id) {
      row.classList.add("context-anchor");
      const selected = document.createElement("strong");
      selected.textContent = "Selected event";
      row.prepend(selected);
    }
    list.append(row);
  }
  section.append(metadata, heading, payload, contextHeading, list);
  if (!data.before.length && !data.after.length) {
    const note = document.createElement("p");
    note.textContent = "No other logs from this service and source were found in this time window.";
    section.append(note);
  }
  return section;
}
