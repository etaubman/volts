(() => {
  const track = document.getElementById("roadmap-track");
  const status = document.getElementById("roadmap-status");
  const summary = document.getElementById("roadmap-filter-status");
  const table = document.getElementById("roadmap-overview");
  if (!track || !status || !summary || !table) return;

  function apply() {
    const trackValue = track.value;
    const statusValue = status.value;
    let shown = 0;
    for (const row of table.tBodies[0].rows) {
      const matchTrack = trackValue === "all" || row.dataset.roadmapTrack === trackValue;
      const matchStatus = statusValue === "all" || row.dataset.roadmapStatus === statusValue;
      const visible = matchTrack && matchStatus;
      row.hidden = !visible;
      const id = row.querySelector("a")?.getAttribute("href")?.split("/")[1];
      const detail = id ? document.getElementById(id) : null;
      if (detail) {
        let node = detail;
        node.hidden = !visible;
        node = node.nextElementSibling;
        while (node && node.tagName !== "H2") {
          node.hidden = !visible;
          node = node.nextElementSibling;
        }
      }
      if (visible) shown += 1;
    }
    summary.textContent = shown === table.tBodies[0].rows.length
      ? `${shown} enhancements`
      : `${shown} of ${table.tBodies[0].rows.length} enhancements`;
  }

  track.addEventListener("change", apply);
  status.addEventListener("change", apply);
  document.getElementById("roadmap-filters")?.addEventListener("submit", (event) => {
    event.preventDefault();
    apply();
  });
})();
