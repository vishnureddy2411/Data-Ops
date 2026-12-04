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
let reasoningEnabled;
let ssoEnabled;
let selected;
let pageCursors = [null];

async function api(path, method = "GET", metadata = null) {
  const response = await fetch(path, {
    method,
    headers: token ? { Authorization: "Bearer " + token } : {},
  });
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
  byId("tenant").textContent = user.tenant + " / " + user.role;
  byId("demo").hidden = !demoEnabled || user.actor !== "demo-operator";
  await refresh();
  await searchMemory();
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

async function refresh() {
  const query = new URLSearchParams({ limit: 50 });
  if (pageCursors.at(-1)) query.set("before", pageCursors.at(-1));
  let nextPage;
  const [incidents, summary] = await Promise.all([
    api("/api/incidents?" + query, "GET", (headers) => { nextPage = headers.get("X-Next-Before"); }),
    api("/api/incidents/summary"),
  ]);
  selected ??= incidents[0]?.id;
  const counts = [
    ["Open incidents", summary.open],
    ["Awaiting approval", summary.awaiting_approval],
    ["Verified recoveries", summary.resolved],
  ];
  byId("stats").replaceChildren(...counts.map(([title, count]) => {
    const stat = node("div", title, "stat");
    stat.append(node("strong", count));
    return stat;
  }));
  byId("queue").replaceChildren(...incidents.map((item) => {
    const button = node("button", item.pipeline, "queue-entry");
    button.setAttribute("aria-current", item.id === selected);
    button.append(node("small", "#" + item.id + " · " + label(item.status)));
    button.onclick = () => run(async () => { selected = item.id; await refresh(); }, button);
    return button;
  }));
  if (!incidents.length) byId("queue").append(node("p", "No incidents recorded.", "empty"));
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
  const incident = await api("/api/incidents/" + selected);
  renderIncident(incident);
}

function renderIncident(incident) {
  const heading = node("section", undefined, "panel");
  const head = node("div", undefined, "detail-head");
  const title = node("div");
  title.append(node("div", "INCIDENT #" + incident.id, "eyebrow"), node("h2", incident.pipeline));
  const badge = node("span", label(incident.status), "badge");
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
      if (operation === "plan" && !incident.hypotheses.some((item) => item.target)) continue;
      const button = node("button", name, actions.children.length ? "" : "primary");
      button.onclick = () => run(async () => {
        const cycle = action && ["approve", "reject", "execute"].includes(operation)
          ? "?cycle=" + action.cycle : "";
        await api("/api/incidents/" + incident.id + "/" + operation + cycle, "POST");
        await refresh();
        if (operation === "verify") await searchMemory();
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
  if (actions.children.length) heading.append(actions);
  const hypotheses = incident.hypotheses.map((item) => [
    item.title, "Rule score " + item.score.toFixed(2) + " · Evidence " + item.evidence.join(", "),
  ]);
  const advisory = incident.advisory;
  const diagnoses = advisory?.hypotheses.map((item) => [
    item.title, item.explanation + " · Evidence " + item.evidence.join(", "),
  ]) || [];
  const evidence = incident.evidence.map((event) => [
    label(event.signal) + " · " + event.value.toLocaleString() + " · " + event.resource,
    time(event.timestamp) + " · " + event.source + " · " + event.event_id +
      (event.signal === "deployment" ? "" : " · threshold " + event.threshold),
  ]);
  const related = incident.related_recoveries.map((entry) => [
    "#" + entry.incident + " · " + entry.pipeline,
    entry.diagnosis + " · " + label(entry.action) + " · " + time(entry.resolved),
  ]);
  byId("detail").replaceChildren(
    heading,
    panel("Root cause hypotheses", hypotheses, "No candidate hypotheses yet."),
    ...(advisory ? [panel(advisory.stale ? "Advisory diagnosis (earlier snapshot)" : "Advisory diagnosis",
      diagnoses, "No advisory hypotheses.")] : []),
    panel("Downstream impact", incident.impact.map((value) => [value]), "No downstream lineage recorded."),
    ...(related.length ? [panel("Similar verified recoveries", related, "")] : []),
    panel("Evidence timeline", evidence, "No evidence recorded."),
    panel("Audit history", incident.audit.map((entry) => [
      entry.event, time(entry.timestamp) + " · " + entry.actor,
    ]), "No audit entries."),
  );
}

async function searchMemory() {
  const query = new URLSearchParams({ q: byId("memory-query").value.trim() });
  const matches = await api("/api/memory?" + query);
  const results = byId("memory-results");
  results.replaceChildren(...matches.map((entry) => {
    const button = node("button", entry.pipeline, "queue-entry");
    button.append(node("small", entry.diagnosis));
    button.onclick = () => run(async () => { selected = entry.incident; await refresh(); }, button);
    return button;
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
  selected = (await api("/api/demo/incident", "POST")).incident_id;
  pageCursors = [null];
  await refresh();
}, event.currentTarget);

run(async () => {
  const config = await api("/api/config");
  demoEnabled = config.demo;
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
