# Q21 observations for #567

The tests ran on Windows 10.0.26300 with Node 22.12.0 and Chromium 149.0.7827.55. Commands below start in apps/console unless noted. The built page uses the same source as a6a00c7. Browser instrumentation and tests ran at 72ec739. Commit 2bd82c5 adds docs and PR test wiring.

| Case | Evidence | Verdict |
|---|---|---|
| Q21-01 | clients/react, `npm ci` and `npm test`, react.txt test 10 | Pass. Session disposal counted before remount. |
| Q21-02 | Same commands, react.txt test 11 | Pass. Two views, 100 intents per simulated second and reversed late callbacks. |
| Q21-03 | `npm exec -- vitest run src/app.test.ts -t Q21` and `npm run coverage`, console.txt | Pass. The new assertion failed on 567e964 before a6a00c7 added the exact missing count. See #566 for the before and after images. |
| Q21-04 | `node qualification.mjs 15 2 60 nightly`, nightly.jsonl | Pass. Real document visibility transitions during a staged reconnect. |
| Q21-05 | `node qualification.mjs 1800 2 60 release`, release.jsonl and console.txt | Pass for two tabs with document-owned worker restarts, 1,800,372 ms, 29 restarts per tab. No in-page worker crash claim. |
| Q21-B1 | `node qualification.mjs 15 N 120 smoke`, smoke-N.jsonl with N = 1, 5, 10 | Blocked. The host reports 100 Hz. Headless cadence cannot qualify 60 or 120 Hz. No paired benchmark verdict. |

The 60 release samples recorded 25,102 updates, one subscription and one worker per page, 120 JS listeners per page, 5,647–5,963 DOM nodes, 2,132,912–2,479,208 bytes of post-GC page heap and no reported partial or stale-status faults. Peak outstanding batches reached five. Every sample drained to zero. Browser target enumeration found no workers after closing both tabs.

Foreground samples observed 17 long tasks (maximum 289 ms), 10,756 DOM updates and up to 577.7 ms from first pending input to observation. Hidden samples recorded six long tasks (maximum 164 ms) and no animation frames. These timings include tab switches and throttling. Headless frame-miss estimates relative to the modal cadence do not measure the requested display targets.

## Controls and limitations

- `node qualification.mjs 4 2 60 negative` injected false LIVE while staging. The assertion failed as expected. See negative.log.
- baseline.jsonl records the initial full duration run at 434cc35. The original scrollbox clipped some rendered rows. Adding a geometry assertion locally on that revision exposed the problem in `node qualification.mjs 7 2 60 nightly` (clipping.log). Only the test viewport changed. The corrected run checks row 80 inside the viewport. The two runs overlapped on the same machine and are functional checks.
- console.txt and react.txt summarize local tests. Local paths and repeated renderer warnings are omitted. React emitted test-renderer deprecation and multiple-renderer warnings.
- Use the refresh procedure in docs/console.md on a qualified display before making performance comparisons.
