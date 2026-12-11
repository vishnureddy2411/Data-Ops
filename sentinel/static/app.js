const byId = (id) => document.getElementById(id);
const node = (tag, value, className) => {
  const element = document.createElement(tag);
  if (value !== undefined) element.textContent = value;
  if (className) element.className = className;
  return element;
};
const label = (value) => value.replaceAll("_", " ");
const time = (value) => new Date(value).toLocaleString();
sessionStorage.removeItem("sentinel-token");
let token;
let user;
let demoEnabled;
let monitoringOnly;
let reasoningEnabled;
let ssoEnabled;
let selected;
let pageCursors = [null];
let telemetryCursors = [null];
let currentPage;
let currentSection;
let refreshVersion = 0;
let navigationVersion = 0;
const pages = {
  overview: ["Overview", "Track streaming incidents, approvals, and verified recoveries."],
  telemetry: ["Telemetry", "See when each pipeline source last reported a health observation."],
  incidents: ["Incidents", "Investigate streaming failures and review pipeline evidence."],
  approvals: ["Approvals", "Review remediation plans awaiting an operator decision."],
  recoveries: ["Recovery history", "Find verified recoveries and revisit their incident records."],
};
const sections = {
  diagnosis: "Diagnosis",
  evidence: "Evidence",
  actions: "Remediation",
  audit: "Audit history",
};

async function loadPage() {
  const [page, id, section] = location.hash.slice(1).split("/");
  const nextPage = Object.hasOwn(pages, page) ? page : "overview";
  if (nextPage !== currentPage) {
    pageCursors = [null];
    telemetryCursors = [null];
  }
  currentPage = nextPage;
  byId("workspace").dataset.page = currentPage;
  currentSection = Object.hasOwn(sections, section) ? section : nextPage === "approvals" ? "actions" : "diagnosis";
  selected = /^[1-9][0-9]*$/.test(id) && Number.isSafeInteger(Number(id)) ? Number(id) : undefined;
  const [title, description] = pages[currentPage];
  document.title = title + " · DataOps Sentinel";
  byId("page-title").textContent = title;
  byId("page-description").textContent = description;
  for (const link of document.querySelectorAll(".side a")) {
    if (link.hash === "#" + currentPage) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  byId("overview").hidden = currentPage !== "overview";
  byId("telemetry").hidden = currentPage !== "telemetry";
  byId("recoveries").hidden = currentPage !== "recoveries";
  byId("incident-workspace").hidden = currentPage !== "incidents" && currentPage !== "approvals";
  byId("queue-title").textContent = currentPage === "approvals" ? "Pending approvals" : "Incident queue";
  byId("queue").replaceChildren();
  byId("detail").replaceChildren();
  byId("previous-incidents").hidden = true;
  byId("next-incidents").hidden = true;
  byId("page-loading").hidden = false;
  const navigation = ++navigationVersion;
  try {
    await refresh();
  } finally {
    if (navigationVersion === navigation) byId("page-loading").hidden = true;
  }
}

function incidentLink(page, id, section) {
  return "#" + page + "/" + id + "/" + section;
}

function navigate(hash) {
  if (location.hash !== hash) history.pushState(null, "", hash);
  byId("page-title").focus({ preventScroll: true });
  window.scrollTo({ top: 0, behavior: "instant" });
  return loadPage();
}

window.addEventListener("hashchange", () => {
  if (location.hash === "#main-content") return;
  if (user) {
    byId("page-title").focus({ preventScroll: true });
    window.scrollTo({ top: 0, behavior: "instant" });
    run(loadPage);
  }
});

async function api(path, method = "GET", metadata = null, payload) {
  const headers = token ? { Authorization: "Bearer " + token } : {};
  if (payload !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(path, { method, headers, body: JSON.stringify(payload) });
  const data = await response.json();
  if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Request failed");
  if (metadata) metadata(response.headers);
  return data;
}

async function run(operation, button) {
  byId("notice").hidden = true;
  if (button) button.disabled = true;
  try {
    await operation();
  } catch (error) {
    byId("notice").textContent = error.message;
    byId("notice").hidden = false;
  } finally {
    if (button) button.disabled = false;
  }
}

async function connect() {
  user = await api("/api/session");
  byId("token").value = "";
  byId("login").hidden = true;
  byId("workspace").hidden = false;
  byId("signout").hidden = false;
  byId("tenant").textContent = user.tenant + " / " + user.role + (monitoringOnly ? " · Monitor only" : "");
  byId("demo").hidden = !demoEnabled || user.actor !== "demo-operator";
  await loadPage();
}

function panel(title, items, empty) {
  const section = node("section", undefined, "panel");
  section.append(node("h3", title));
  const list = node("ul", undefined, "rows");
  for (const [heading, description] of items) {
    const row = node("li", heading);
    if (description) row.append(node("small", description));
    list.append(row);
  }
  section.append(items.length ? list : node("p", empty, "empty"));
  return section;
}

function incidentEntry(item, href) {
  const link = node("a", undefined, "queue-entry");
  link.append(node("span", item.pipeline, "incident-name"));
  link.href = href;
  const status = item.manually_closed ? "Closed by operator" : label(item.status);
  link.append(node("small", "#" + item.id));
  const badge = node("span", status, "badge");
  badge.dataset.status = item.status;
  link.append(badge);
  return link;
}

async function refresh() {
  const version = ++refreshVersion;
  if (currentPage === "telemetry") {
    await refreshTelemetry(telemetryCursors, version);
    return;
  }
  if (currentPage === "recoveries") {
    await searchMemory();
    return;
  }
  const overview = currentPage === "overview";
  const approvals = currentPage === "approvals";
  const query = new URLSearchParams({ limit: overview ? 5 : 50 });
  if (approvals) query.set("status", "awaiting_approval");
  if (!overview && pageCursors.at(-1)) query.set("before", pageCursors.at(-1));
  let nextPage;
  const [incidents, summary] = await Promise.all([
    api("/api/incidents?" + query, "GET", (headers) => { nextPage = headers.get("X-Next-Before"); }),
    overview ? api("/api/incidents/summary") : null,
  ]);
  if (version !== refreshVersion) return;
  if (overview) {
    const counts = [
      ["Open incidents", summary.open, "#incidents", "◇", "open"],
      ["Awaiting approval", summary.awaiting_approval, "#approvals", "✓", "pending"],
      ["Verified recoveries", summary.resolved, "#recoveries", "↺", "resolved"],
    ];
    byId("stats").replaceChildren(...counts.map(([title, count, href, icon, kind]) => {
      const stat = node("a", undefined, "stat");
      stat.href = href;
      stat.dataset.kind = kind;
      const symbol = node("span", icon, "stat-icon");
      symbol.setAttribute("aria-hidden", "true");
      const arrow = node("span", "→", "stat-arrow");
      arrow.setAttribute("aria-hidden", "true");
      stat.append(symbol, arrow, node("strong", count), node("span", title, "stat-label"));
      return stat;
    }));
    byId("recent").replaceChildren(...incidents.map((item) =>
      incidentEntry(item, incidentLink("incidents", item.id, "diagnosis"))));
    if (!incidents.length) byId("recent").append(node("p", "No incidents recorded.", "empty"));
    return;
  }
  if (approvals && !incidents.some((item) => item.id === selected)) selected = undefined;
  selected ??= incidents[0]?.id;
  byId("queue").replaceChildren(...incidents.map((item) => {
    const link = incidentEntry(item, incidentLink(currentPage, item.id, currentSection));
    if (item.id === selected) link.setAttribute("aria-current", "true");
    return link;
  }));
  if (!incidents.length) byId("queue").append(node("p",
    approvals ? "No plans awaiting approval." : "No incidents recorded.", "empty"));
  const previous = byId("previous-incidents");
  const next = byId("next-incidents");
  previous.hidden = pageCursors.length === 1;
  next.hidden = !nextPage;
  const changePage = (cursors, button) => run(async () => {
    const priorCursors = pageCursors;
    const priorSelection = selected;
    pageCursors = cursors;
    selected = undefined;
    try {
      await refresh();
    } catch (error) {
      pageCursors = priorCursors;
      selected = priorSelection;
      throw error;
    }
  }, button);
  previous.onclick = () => changePage(pageCursors.slice(0, -1), previous);
  next.onclick = () => changePage([...pageCursors, nextPage], next);

  if (!selected) {
    byId("detail").replaceChildren(panel("Incident details", [], "An incident will appear here when telemetry crosses a threshold."));
    return;
  }
  const incidentPath = "/api/incidents/" + selected;
  const historySection = ["evidence", "audit"].includes(currentSection) ? currentSection : null;
  const [incident, historyPage] = await Promise.all([
    api(incidentPath + "?include_history=false"),
    historySection ? api(incidentPath + "/" + historySection) : null,
  ]);
  if (version === refreshVersion) renderIncident(incident, historyPage);
}

function renderIncident(incident, historyPage) {
  const heading = node("section", undefined, "panel");
  const head = node("div", undefined, "detail-head");
  const title = node("div");
  title.append(node("div", "INCIDENT #" + incident.id, "eyebrow"), node("h2", incident.pipeline));
  const badge = node("span", incident.manually_closed ? "Closed by operator" : label(incident.status), "badge");
  badge.dataset.status = incident.status;
  head.append(title, badge);
  heading.append(head, node("p", "Opened " + time(incident.opened)));
  const actions = node("div", undefined, "actions");
  const choices = {
    investigating: [["Plan simulated rollback", "plan"]],
    awaiting_approval: [["Approve simulation", "approve"], ["Reject", "reject"]],
    approved: [["Run simulation", "execute"]],
    verifying: [["Verify recovery", "verify"]],
  };
  const action = incident.actions[0];
  const live = action?.kind === "kubernetes_image_rollback";
  const restart = action?.kind === "flink_stateful_restart";
  if (restart) {
    choices.awaiting_approval[0][0] = "Approve Flink restart";
    choices.approved[0][0] = "Start Flink restart";
  }
  if (live) {
    choices.awaiting_approval[0][0] = "Approve image rollback";
    choices.approved[0][0] = "Apply image rollback";
  }
  if (restart) heading.append(node("p", "Flink restart · " + action.expected.resource +
    " · " + action.expected.upgrade_mode + " · " + label(action.state), "empty"));
  if (action && !restart) heading.append(node("p", (live ? "Kubernetes image rollback · " : "Simulated rollback · ") + action.expected.resource +
    " at revision " + action.expected.revision + " · " + label(action.state), "empty"));
  if (live) heading.append(node("p", action.expected.namespace + "/" + action.expected.deployment +
    " · " + action.expected.container + " → " + action.expected.previous_image, "muted"));
  if (user.role === "operator") {
    for (const [name, operation] of choices[incident.status] || []) {
      if (monitoringOnly && ["plan", "approve", "execute"].includes(operation)) continue;
      if (operation === "plan" && !incident.hypotheses.some((item) => item.target)) continue;
      const button = node("button", name, actions.children.length ? "" : "primary");
      button.onclick = () => run(async () => {
        const cycle = action && ["approve", "reject", "execute"].includes(operation)
          ? "?cycle=" + action.cycle : "";
        await api("/api/incidents/" + incident.id + "/" + operation + cycle, "POST");
        if (currentPage === "approvals" && ["approve", "reject"].includes(operation)) {
          await navigate(incidentLink("incidents", incident.id, "actions"));
        } else await refresh();
      }, button);
      actions.append(button);
    }
    if (incident.live_rollback_available) {
      const livePlan = node("button", "Plan Kubernetes image rollback");
      livePlan.onclick = () => run(async () => {
        await api("/api/incidents/" + incident.id + "/plan?live=true", "POST");
        await refresh();
      }, livePlan);
      actions.append(livePlan);
    }
    for (const resource of incident.flink_restart_resources) {
      const restartPlan = node("button", "Plan Flink restart · " + resource);
      restartPlan.onclick = () => run(async () => {
        const query = new URLSearchParams({ restart_resource: resource });
        await api("/api/incidents/" + incident.id + "/plan?" + query, "POST");
        await refresh();
      }, restartPlan);
      actions.append(restartPlan);
    }
    if (reasoningEnabled) {
      const analyze = node("button", "Generate advisory diagnosis");
      analyze.onclick = () => run(async () => {
        await api("/api/incidents/" + incident.id + "/analyze", "POST");
        await refresh();
      }, analyze);
      actions.append(analyze);
    }
    if (demoEnabled && user.actor === "demo-operator" && incident.status === "verifying" &&
        incident.pipeline === "payments-enrichment") {
      const sample = node("button", "Ingest sample recovery");
      sample.onclick = () => run(async () => { await api("/api/demo/recovery", "POST"); await refresh(); }, sample);
      actions.append(sample);
    }
  }
  const tabs = node("nav", undefined, "incident-nav");
  tabs.setAttribute("aria-label", "Incident sections");
  for (const [section, name] of Object.entries(sections)) {
    const link = node("a", name);
    link.href = incidentLink(currentPage, incident.id, section);
    if (section === currentSection) link.setAttribute("aria-current", "page");
    tabs.append(link);
  }
  const hypotheses = incident.hypotheses.map((item) => [
    item.title, "Rule score " + item.score.toFixed(2) + " · Evidence " + item.evidence.join(", "),
  ]);
  const advisory = incident.advisory;
  const diagnoses = advisory?.hypotheses.map((item) => [
    item.title, item.explanation + " · Evidence " + item.evidence.join(", "),
  ]) || [];
  const related = incident.related_recoveries.map((entry) => [
    "#" + entry.incident + " · " + entry.pipeline,
    entry.diagnosis + " · " + label(entry.action) + " · " + time(entry.resolved),
  ]);
  const views = {
    diagnosis: () => [
      panel("Root cause hypotheses", hypotheses, "No candidate hypotheses yet."),
      ...(advisory ? [panel(advisory.stale ? "Advisory diagnosis (earlier snapshot)" : "Advisory diagnosis",
        diagnoses, "No advisory hypotheses.")] : []),
      panel("Downstream impact", incident.impact.map((value) => [value]), "No downstream lineage recorded."),
      ...(related.length ? [panel("Similar verified recoveries", related, "")] : []),
    ],
    evidence: () => [historyPanel(incident.id, "evidence", historyPage)],
    actions: () => {
      const controls = panel("Remediation", [], actions.children.length ? "" : "No operator actions available.");
      if (actions.children.length) controls.replaceChildren(node("h3", "Remediation"), actions);
      if (monitoringOnly) controls.prepend(node("p", "Monitor-only mode is active.", "muted"));
      if (user.role === "operator" && incident.status === "investigating") {
        return [controls, closurePanel(incident)];
      }
      return [controls];
    },
    audit: () => [historyPanel(incident.id, "audit", historyPage)],
  };
  byId("detail").replaceChildren(heading, tabs, ...views[currentSection]());
}

function historyPanel(incident, section, firstPage) {
  const title = section === "evidence" ? "Evidence timeline" : "Audit history";
  let cursor = firstPage.next;
  const items = [...firstPage.items];
  const container = node("div");
  const more = node("button", "Load older");
  more.className = "empty";
  function render() {
    const rows = items.map((entry) => section === "audit" ? [
      entry.event, time(entry.timestamp) + " · " + entry.actor,
    ] : [
      label(entry.signal) + " · " + entry.value.toLocaleString() + " · " + entry.resource,
      time(entry.timestamp) + " · " + entry.source + " · " + entry.event_id +
        (entry.signal === "deployment" ? "" : " · threshold " + entry.threshold),
    ]);
    const content = panel(title, rows, "No entries recorded.");
    container.replaceChildren(content);
    if (cursor) content.append(more);
  }
  more.onclick = () => run(async () => {
    const query = new URLSearchParams(cursor);
    const page = await api("/api/incidents/" + incident + "/" + section + "?" + query);
    items.push(...page.items);
    cursor = page.next;
    render();
  }, more);
  render();
  return container;
}

function closurePanel(incident) {
  const section = node("section", undefined, "panel");
  section.append(node("h3", "Close incident"));
  const form = node("form");
  const outcomes = node("select");
  outcomes.id = "closure-outcome";
  for (const [value, name] of [
    ["", "Choose an outcome"], ["recovered_externally", "Recovered outside Sentinel"],
    ["false_positive", "False positive"],
  ]) {
    const option = node("option", name);
    option.value = value;
    outcomes.append(option);
  }
  outcomes.required = true;
  const outcomeLabel = node("label", "Outcome");
  outcomeLabel.htmlFor = outcomes.id;
  const reason = node("textarea");
  reason.id = "closure-reason";
  reason.maxLength = 400;
  reason.required = true;
  const reasonLabel = node("label", "Reason recorded in audit history");
  reasonLabel.htmlFor = reason.id;
  const submit = node("button", "Close incident");
  form.append(outcomeLabel, outcomes, reasonLabel, reason, submit);
  form.onsubmit = (event) => {
    event.preventDefault();
    run(async () => {
      await api("/api/incidents/" + incident.id + "/close", "POST", null, {
        outcome: outcomes.value, reason: reason.value,
      });
      await navigate(incidentLink("incidents", incident.id, "audit"));
    }, submit);
  };
  section.append(form);
  return section;
}

function renderExpectedSources(entries) {
  const results = byId("expected-sources");
  const items = entries.map((entry) => [
    entry.pipeline + " · " + entry.source + " · " + entry.resource + " · " + label(entry.signal),
    label(entry.state) + " · " + (entry.last_observed ? time(entry.last_observed) : "No observations") +
      " · Maximum age " + entry.max_age_seconds + " seconds",
  ]);
  results.replaceChildren(panel("Expected sources", items, "No expected sources configured for this workspace."));
}

async function refreshTelemetry(cursors, version) {
  const cursor = cursors.at(-1);
  const query = new URLSearchParams(cursor ? {
    after_pipeline: cursor.pipeline, after_source: cursor.source,
  } : {});
  const [report, expected] = await Promise.all([
    api("/api/telemetry?" + query), api("/api/telemetry/expected"),
  ]);
  if (version !== refreshVersion) return;
  telemetryCursors = cursors;
  renderExpectedSources(expected);
  const results = byId("telemetry-results");
  results.replaceChildren();
  if (!report.observations.length) {
    results.append(node("p", "No observations on this page.", "empty"));
  } else {
    const table = node("table", undefined, "telemetry-table");
    const head = table.createTHead().insertRow();
    for (const title of ["Pipeline", "Source", "Last observation", "Freshness"]) {
      const column = node("th", title);
      column.scope = "col";
      head.append(column);
    }
    const body = table.createTBody();
    for (const observation of report.observations) {
      const age = Date.parse(report.as_of) - Date.parse(observation.last_observed);
      const stale = age > 300_000;
      const row = body.insertRow();
      for (const value of [observation.pipeline, observation.source, time(observation.last_observed)]) {
        row.insertCell().textContent = value;
      }
      const badge = node("span", stale ? "Stale" : "Recent", "badge");
      badge.dataset.status = stale ? "awaiting_approval" : "resolved";
      row.insertCell().append(badge);
    }
    results.append(table);
  }
  const previous = byId("previous-telemetry");
  const next = byId("next-telemetry");
  previous.hidden = cursors.length === 1;
  next.hidden = report.next === null;
  previous.onclick = () => run(() => refreshTelemetry(cursors.slice(0, -1), ++refreshVersion), previous);
  next.onclick = () => run(() => refreshTelemetry([...cursors, report.next], ++refreshVersion), next);
}

async function searchMemory() {
  const query = new URLSearchParams({ q: byId("memory-query").value.trim() });
  const matches = await api("/api/memory?" + query);
  const results = byId("memory-results");
  results.replaceChildren(...matches.map((entry) => {
    const link = node("a", entry.pipeline, "queue-entry");
    link.href = incidentLink("incidents", entry.incident, "diagnosis");
    link.append(node("small", entry.diagnosis));
    return link;
  }));
  if (!matches.length) results.append(node("p", "No matching recoveries.", "empty"));
}

byId("memory-form").onsubmit = (event) => {
  event.preventDefault();
  run(searchMemory, event.submitter);
};

byId("login-form").onsubmit = (event) => {
  event.preventDefault();
  token = byId("token").value;
  run(connect, event.submitter);
};
byId("refresh-telemetry").onclick = (event) => run(refresh, event.currentTarget);
byId("refresh").onclick = (event) => run(refresh, event.currentTarget);
byId("signout").onclick = (event) => run(async () => {
  if (ssoEnabled) {
    const response = await fetch("/api/auth/logout", { method: "POST" });
    if (!response.ok) throw new Error("Sign-out failed");
  }
  token = undefined;
  location.assign("/");
}, event.currentTarget);
byId("demo").onclick = (event) => run(async () => {
  const incident = (await api("/api/demo/incident", "POST")).incident_id;
  pageCursors = [null];
  await navigate(incidentLink("incidents", incident, "diagnosis"));
}, event.currentTarget);

run(async () => {
  const config = await api("/api/config");
  demoEnabled = config.demo;
  monitoringOnly = config.monitor_only;
  reasoningEnabled = config.reasoning;
  ssoEnabled = config.sso;
  byId("sso").hidden = !ssoEnabled;
  if (new URLSearchParams(location.search).get("signin") === "failed") {
    history.replaceState(null, "", "/");
    byId("login").hidden = false;
    throw new Error("Sign-in failed. Try again or contact your identity provider administrator.");
  }
  if (!token && demoEnabled) token = "sentinel-demo-local";
  if (token) {
    try { await connect(); }
    catch (error) {
      byId("login").hidden = false;
      throw error;
    }
  } else if (ssoEnabled) {
    try { await connect(); }
    catch { byId("login").hidden = false; }
  } else byId("login").hidden = false;
});
