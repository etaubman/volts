# Review backlog working copy

[`review-backlog.csv`](review-backlog.csv) maps each proposed review case to tests that already exist at revision `bed55bb3c028b20a024fb8aff80fe85509439343`.

Status values:

- `existing` — an existing test checks the required observation
- `partial` — related tests exist, and the required observation is not fully checked
- `new` — no matching test
- `blocked` — a named prerequisite is missing

Each row records the case ID, revision, literal command, pass or fail, evidence location and any blocked prerequisite. `not_run` means the mapped command was not executed for that row. Release checks stay blocked until the named host or artifact prerequisite is available.

The [roadmap](../ROADMAP.md) Test coverage table uses the counts in this file.
