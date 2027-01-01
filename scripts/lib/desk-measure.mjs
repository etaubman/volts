const integer = (n) => Number.isSafeInteger(n) && n >= 0;

function requireData(condition, reason) {
  if (!condition) throw new Error(reason);
}

function p99(values) {
  requireData(values.length > 0 && values.every(integer), "empty or invalid sample series");
  return [...values].sort((a, b) => a - b)[Math.ceil(values.length * 0.99) - 1];
}

function tail(values, limit) {
  const value = p99(values);
  const late = values.filter((n) => n > limit).length;
  const note = values.length < 10000 ? " (descriptive)" : "";
  return {
    verdict: value <= limit ? "PASS" : "FAIL",
    measured: `p99 ${value} ns${note}, ${late}/${values.length} above limit`,
  };
}

export function deskMeasurements(doc, score) {
  const m = doc.measurement;
  const cfg = doc.configuration;
  const users = cfg.users;
  function readers() {
    requireData(m, "NOT MEASURED — missing reader traces");
    requireData(integer(users) && users > 0 && m.readers?.length === users &&
      new Set(m.readers.map((r) => r.user)).size === users &&
      m.readers.every((r) => integer(r.user) && r.user < users &&
        typeof r.slow === "boolean" && typeof r.rejoin === "boolean"), "missing or duplicate reader");
    requireData(integer(m.start) && integer(m.end) && m.end - m.start === cfg.seconds * 1e9 &&
      m.periodNs === 250000000 && m.scenario === cfg.measure, "invalid measurement window");
    requireData(doc.socketsReady === users, "authenticated session count differs from reader count");
    return m.readers;
  }
  function timeline() {
    requireData(m.quoteAckNs?.length === cfg.market * cfg.seconds &&
      m.quoteAckNs.length > 0 && m.quoteAckNs.every((v, i, xs) =>
        integer(v) && v >= m.start && (!i || v >= xs[i - 1])), "incomplete quote timeline");
    if (!("quoteCommitNs" in m || "commitToReceipt" in m)) return m.quoteAckNs;
    const commits = m.quoteCommitNs;
    requireData(Array.isArray(commits) && commits.length === m.quoteAckNs.length &&
      commits.every((t, i) => integer(t) && t >= m.start && t <= m.quoteAckNs[i] &&
        (i < 40 || t >= commits[i - 40])), "incomplete or inconsistent broker commit trace");
    return commits;
  }
  function ages() {
    const rs = readers();
    const eligibility = timeline();
    requireData(rs.every((r) => r.agesNs?.length === cfg.seconds * 4 &&
      r.agesNs.every(integer)), "missing scheduled samples");
    // Derive the first absent version independently of the driver's modular
    // arithmetic by scanning forward from the last displayed source position.
    const { books, symbols, visible, overscanPerSide } = doc.universe;
    requireData(books === 40 && symbols === 5000 && visible === 80 && overscanPerSide === 20,
      "unsupported desk geometry");
    for (const r of rs) {
      let cursor = 0, offset = 0, head = 125, previous = m.start;
      for (const [index, age] of r.agesNs.entries()) {
        const tick = m.start + (index + 1) * m.periodNs;
        while (cursor < r.paints.length && r.paints[cursor][0] <= tick) {
          const [time, skip, cut] = r.paints[cursor++];
          requireData(integer(time) && time >= previous && integer(skip) && skip <= 5 &&
            integer(cut) && cut >= head, "invalid paint sequence");
          previous = time;
          head = cut;
          offset = skip;
        }
        let q = head - 125;
        while (q % 125 < offset + 20 || q % 125 >= offset + 100) q++;
        const receipt = eligibility[q * books + r.user % books];
        requireData(age === (receipt === undefined ? 0 : Math.max(0, tick - receipt)),
          "age differs from painted cut for reader " + r.user);
      }
    }
    return rs;
  }
  const rows = [];
  if (m || cfg.measure) {
    rows.push(score("changed-row-display-p99", "version changes at paint", () => {
      requireData(doc.status === "reconciled", "incomplete screen run");
      const samples = [];
      const delivery = [];
      const rs = readers();
      timeline();
      for (const r of rs) {
        for (const [now, , , changes] of r.paints) {
          for (const [seq, sent, received, applied, , fresh] of changes) {
            requireData([sent, received, applied, now].every(integer) &&
              sent <= received && received <= applied && applied <= now, "invalid change clock");
            if (m.quoteCommitNs) {
              const commit = m.quoteCommitNs[(seq - 1) * 40 + r.user % 40];
              requireData(integer(seq) && seq > 0 && sent <= commit && commit <= received,
                "commit outside the delivery window");
              if (fresh) delivery.push(received - commit);
            }
            if (fresh) samples.push(now - sent);
          }
        }
      }
      requireData(samples.length === m.changed.samples && p99(samples) === m.changed.p99Ns,
        "changed samples disagree");
      const result = tail(samples, 500000000);
      if (m.quoteCommitNs) {
        const value = p99(delivery);
        requireData(delivery.length === m.commitToReceipt?.samples &&
          value === m.commitToReceipt.p99Ns, "delivery samples disagree");
        result.measured += ", commit to receipt p99 " + value + " ns" +
          (delivery.length < 10000 ? " (descriptive)" : "");
      } else {
        result.measured += ", exact delivery unavailable";
      }
      return result;
    }));
  }
  rows.push(score("all-user-stricter-pooled-p99", "all scheduled ticks", () => {
    const rs = ages();
    const result = tail(rs.flatMap((r) => r.agesNs), 500000000);
    const worst = rs.map((r) => ({ user: r.user, value: p99(r.agesNs) }))
      .sort((a, b) => b.value - a.value)[0];
    result.measured += ", worst reader " + worst.user + " p99 " + worst.value + " ns";
    return result;
  }));
  rows.push(score("healthy-reader-steady-age", "maximum per healthy reader", () => {
    const rs = ages();
    const healthy = rs.filter((r) => !r.slow && !r.rejoin);
    requireData(healthy.length, "no healthy readers");
    const maxima = healthy.map((r) => Math.max(...r.agesNs));
    const failed = maxima.filter((v) => v > 500000000).length;
    return { verdict: failed ? "FAIL" : "PASS",
      measured: `max ${Math.max(...maxima)} ns, ${failed}/${healthy.length} over limit, ${rs.length - healthy.length} planned fault readers` };
  }));
  rows.push(score("repair-p99", "resume to validated image", () => {
    const faults = readers().filter((r) => r.rejoin);
    requireData(faults.length && faults.length === Math.round(users / 10), "missing planned repairs");
    return tail(faults.map((r) => {
      requireData(integer(r.resume) && integer(r.repaired) && r.resume >= m.start &&
        r.repaired >= r.resume, "incomplete repair");
      return r.repaired - r.resume;
    }), 5000000000);
  }));
  rows.push(score("drain", "independent reconciliation", () => {
    const rs = readers();
    const matched = rs.filter((r) => integer(r.drained) && r.drained >= m.end);
    const complete = matched.length === users && doc.verifiedAtDrain === users &&
      doc.status === "reconciled" && integer(doc.expectedCritical) &&
      doc.expectedCritical === doc.observedCritical;
    const measured = `${matched.length}/${users} reconciled, last ${Math.max(0, ...matched.map((r) => r.drained - m.end))} ns`;
    if (m.scenario === "D3") return { verdict: "INVALID", measured,
      reason: "D3 recovery " + (complete ? "complete" : "incomplete") + ", outside drain gate" };
    requireData(["D1", "D2", "D4"].includes(m.scenario), "unknown scenario");
    return { verdict: complete && matched.every((r) => r.drained - m.end <= 30e9) ? "PASS" : "FAIL", measured };
  }));
  return rows;
}
