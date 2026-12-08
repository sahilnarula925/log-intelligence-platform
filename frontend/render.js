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

export function renderResult(result, query) {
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
    ["score", Number(result.score).toFixed(4)],
  ];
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
  return item;
}
