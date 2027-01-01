# Run the Volts user guide

The [website directory](../website/) contains the [public guide](https://volts.ethantaubman.com/) and its Markdown exports. The message lab, filter builder and diagrams run locally with sample data. The SDK examples show the actual programs from the checkout. Run them in a terminal to connect to a broker.

Serve the static files from the repository root.

```sh
python3 -m http.server 8081 --bind 127.0.0.1 --directory website
```

Open [the guide](http://127.0.0.1:8081/), [try the message lab](http://127.0.0.1:8081/#lab) or [inspect a Python snapshot](http://127.0.0.1:8081/#examples/python-snapshot). Stop the server with Ctrl+C. No build is required. A static host can also serve the directory under a subpath.

## Update an SDK example

1. Edit the program under [examples](../examples/README.md). For a new task, add an entry to [catalog.json](../examples/catalog.json) and a matching case to the language's `run.sh`. Keep `readings` first. Give each recipe two to four walkthrough notes. The [broker launcher](../crates/volts-broker/examples/sdk.rs) reads the same catalog.
2. Run the task on a fresh broker. Check the assertions and update the sample output in the catalog. Abbreviate variable keys and long frames with `…`.
3. Run the generator with Node.js 24. Commit the updated [example index](../examples/README.md), [HTML guide](../website/index.html) and [full Markdown guide](../website/llms-full.txt) with the source.

```sh
./examples/run python snapshot
node scripts/sync-examples.mjs
node scripts/sync-examples.mjs --check
```

The generator replaces only the marked example sections. Deep links use `#examples/<language>-<task>`. The browser preserves the selected task when the next language supports it. Otherwise it opens that language’s first program.

## Edit a chapter

- Maintain chapter order in `scripts/rewrite-docs.mjs`. That script writes navigation, breadcrumbs, the print index, [content.js](../website/js/content.js), [index.html](../website/index.html) and the Markdown exports. Use `#chapter` or `#chapter/section` for links.
- Update the [chapter index](../website/llms.txt) and [full guide](../website/llms-full.txt) in the same change. **Use with AI** copies the local Markdown file. Its shareable URL and starter prompt point to the public site.
- Keep scripts, images and fonts local. The repository guide has no visitor tracking. A public deployment overlay may inject extra CSS, a source link and a privacy-oriented analytics script. Document those files in the deployment manifest. The overlay is not required to read the guide. Navigation also remembers collapsed groups. Keep the guide independent of a running broker.
- Generation pipeline: `node scripts/generate-api-docs.mjs`, `node scripts/verify-api-examples.mjs`, `node scripts/render-docs-pages.mjs`, `node scripts/rewrite-docs.mjs`, `node scripts/sync-examples.mjs`. Check mode must not change tracked files. Do not hand-edit generated HTML.
- Roadmap status lives in [website/data/roadmap.json](../website/data/roadmap.json). `rewrite-docs.mjs` renders the Roadmap page and `ROADMAP.md` from that file. After a status change, run `node scripts/check-roadmap.mjs`.

## Update benchmarks and diagrams

- Start with the [WSL2 report](operations/wsl2-performance.md). Update the overview, Why Volts, Performance, Roadmap and both Markdown exports together. State the receipt level and distinguish measured results, published goals and the experimental subscriber budget. Keep the archived Windows sweep separate.
- Copy [the sustained trials](operations/sustained-scaling.csv) into [the static directory](../website/data/sustained-scaling.csv). The chart reads the accessible table in `#performance/scaling`. The test recalculates its medians, ranges and limits from the CSV.
- For [hardware tuning](../website/js/performance.js), check the Bash commands on Linux before publishing. Redetect the allowed sibling groups in the shell that will run the benchmark. Verify the process masks and the actual owner pin results after publishing. [Placement checks](../website/data/placement-checks.csv) are individual command checks. Keep them separate from the three-round subscriber study.
- Match [diagram paths](../website/js/architecture.js) to the session, topic owner, engine and replication implementations. Keep the home demo and playground on [the same trace](../website/js/lab-trace.js). Confirm the two readers get different events on a final fill.

## Check the site

The [browser test](../scripts/test-website.mjs) uses the console’s Playwright dependency. It serves files under a simulated subpath, follows every guide route, checks local assets and GitHub file paths against the checkout, compares examples to source and rejects unexpected network requests. It also checks responsive layouts, print, chart data and hardware commands.

```sh
npm ci --prefix apps/console
apps/console/node_modules/.bin/playwright install chromium
node scripts/sync-examples.mjs --check
node scripts/check-links.mjs
# Optional live pass against a static server of website/:
# VOLTS_GUIDE_ORIGIN=http://127.0.0.1:4173 node scripts/check-links.mjs --live
node scripts/check-guide-claims.mjs
node scripts/check-duplicate-json.mjs
node scripts/check-guide-revisions.mjs
node scripts/check-guide-generation.mjs
node scripts/check-roadmap.mjs
node scripts/check-guide-audit-p2.mjs
node scripts/test-website.mjs
cargo build --locked -p volts-broker --bin volts-broker -p volts-cli --bin volts-cli
node scripts/check-cli-args.mjs
python3 scripts/check-guide-recipes.py
node scripts/check-guide-p1.mjs
node scripts/check-api-audit.mjs
node scripts/check-api-evidence.mjs
```

If Chromium is already installed, skip the browser download and run `CHROMIUM_PATH=/usr/bin/chromium node scripts/test-website.mjs` with its path. For the live SDK tests, use [the qualification guide](operations/qualification.md).
