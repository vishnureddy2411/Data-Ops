const byId = (id) => document.getElementById(id);
const number = new Intl.NumberFormat();
const minute = (epoch) => new Date(epoch * 1000).toISOString().slice(11, 16);
async function refresh() {
  try {
    const response = await fetch("./data.json", { cache: "no-store" });
    if (!response.ok) throw new Error("Snapshot unavailable");
    const { minutes } = await response.json();
    const now = Math.floor(Date.now() / 60000) * 60;
    const visible = minutes.filter((row) => row.minute_epoch >= now - 29 * 60 && row.minute_epoch <= now);
    const latest = minutes.at(-1);
    const live = latest && now - latest.minute_epoch <= 120;
    byId("status").textContent = live ? "Live" : "Delayed";
    byId("status").dataset.state = live ? "live" : "delayed";
    byId("updated").textContent = latest ? "Latest bucket " + minute(latest.minute_epoch) + " UTC" : "Waiting for the first summary.";
    for (const [id, key] of [["count", "edits"], ["added", "bytes_added"], ["removed", "bytes_removed"]]) {
      byId(id).textContent = visible.length ? number.format(visible.reduce((sum, row) => sum + row[key], 0)) : "—";
    }
    const maximum = Math.max(1, ...visible.map((row) => row.edits));
    const counts = new Map(visible.map((row) => [row.minute_epoch, row.edits]));
    byId("bars").replaceChildren(...Array.from({ length: 30 }, (_, index) => {
      const bar = document.createElement("span");
      const epoch = now - (29 - index) * 60;
      bar.style.height = ((counts.get(epoch) || 0) / maximum * 100) + "%";
      bar.title = minute(epoch) + " UTC · " + (counts.has(epoch) ? counts.get(epoch) + " edits" : "No summary");
      return bar;
    }));
    byId("rows").replaceChildren(...visible.toReversed().map((row) => {
      const tr = document.createElement("tr");
      for (const value of [minute(row.minute_epoch), row.edits, row.bytes_added, row.bytes_removed]) {
        const cell = tr.insertCell();
        cell.textContent = typeof value === "number" ? number.format(value) : value;
      }
      return tr;
    }));
  } catch {
    byId("status").textContent = "Feed unavailable";
    byId("status").dataset.state = "delayed";
  }
}
refresh();
setInterval(refresh, 15_000);
