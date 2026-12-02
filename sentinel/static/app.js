const byId = (id) => document.getElementById(id);
const node = (tag, value, className) => {
  const element = document.createElement(tag);
  if (value !== undefined) element.textContent = value;
  if (className) element.className = className;
  return element;
};
const label = (value) => value.replaceAll("_", " ");
const time = (value) => new Date(value).toLocaleString();
let token = sessionStorage.getItem("sentinel-token");
let user;
let demoEnabled;
let selected;

async function api(path, method = "GET") {
  const response = await fetch(path, {
    method,
    headers: token ? { Authorization: "Bearer " + token } : {},
  });
  const data = await response.json();
  if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Request failed");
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
  sessionStorage.setItem("sentinel-token", token);
  byId("login").hidden = true;
  byId("workspace").hidden = false;
  byId("signout").hidden = false;
  byId("tenant").textContent = user.tenant + " / " + user.role;
  byId("demo").hidden = !demoEnabled || user.actor !== "demo-operator";
  await refresh();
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
  const incidents = await api("/api/incidents");
  if (!incidents.some((item) => item.id === selected)) selected = incidents[0]?.id;
  const counts = [
    ["Open incidents", incidents.filter((item) => item.status !== "resolved").length],
    ["Awaiting approval", incidents.filter((item) => item.status === "awaiting_approval").length],
    ["Verified recoveries", incidents.filter((item) => item.status === "resolved").length],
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
  if (action) heading.append(node("p", "Simulated rollback · " + action.expected.resource +
    " at revision " + action.expected.revision + " · " + label(action.state), "empty"));
  if (user.role === "operator") {
    for (const [name, operation] of choices[incident.status] || []) {
      if (operation === "plan" && !incident.hypotheses.some((item) => item.target)) continue;
      const button = node("button", name, actions.children.length ? "" : "primary");
      button.onclick = () => run(async () => {
        await api("/api/incidents/" + incident.id + "/" + operation, "POST");
        await refresh();
      }, button);
      actions.append(button);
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
  const evidence = incident.evidence.map((event) => [
    label(event.signal) + " · " + event.value.toLocaleString() + " · " + event.resource,
    time(event.timestamp) + " · " + event.source + " · " + event.event_id +
      (event.signal === "deployment" ? "" : " · threshold " + event.threshold),
  ]);
  byId("detail").replaceChildren(
    heading,
    panel("Root cause hypotheses", hypotheses, "No candidate hypotheses yet."),
    panel("Downstream impact", incident.impact.map((value) => [value]), "No downstream lineage recorded."),
    panel("Evidence timeline", evidence, "No evidence recorded."),
    panel("Audit history", incident.audit.map((entry) => [
      entry.event, time(entry.timestamp) + " · " + entry.actor,
    ]), "No audit entries."),
  );
}

byId("login-form").onsubmit = (event) => {
  event.preventDefault();
  token = byId("token").value;
  run(connect, event.submitter);
};
byId("refresh").onclick = (event) => run(refresh, event.currentTarget);
byId("signout").onclick = () => {
  sessionStorage.removeItem("sentinel-token");
  location.reload();
};
byId("demo").onclick = (event) => run(async () => {
  selected = (await api("/api/demo/incident", "POST")).incident_id;
  await refresh();
}, event.currentTarget);

run(async () => {
  demoEnabled = (await api("/api/config")).demo;
  if (!token && demoEnabled) token = "sentinel-demo-local";
  if (token) {
    try { await connect(); }
    catch (error) {
      byId("login").hidden = false;
      throw error;
    }
  } else byId("login").hidden = false;
});
