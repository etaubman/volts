# Run the Volts user guide

The [website directory](../website/) contains the static [public guide](https://volts.ethantaubman.com/). It includes the message lab, architecture diagrams, filters, search, print layouts, screenshots and downloadable guide text. The examples on the page use local sample data. You can explore them without running a broker.

From the repository root, serve just the website directory.

```sh
python3 -m http.server 8081 --bind 127.0.0.1 --directory website
```

Open [the guide](http://127.0.0.1:8081/) or jump to the [message lab](http://127.0.0.1:8081/#lab). Stop the server with Ctrl+C. No build is required. A static host can serve the same directory under a subpath.

## Maintain the guide

- Edit chapters in [index.html](../website/index.html). Keep chapter IDs in sync with [the navigation and sample data](../website/js/content.js). Links use `#chapter` or `#chapter/section`.
- Update [the chapter index](../website/llms.txt) and [full Markdown guide](../website/llms-full.txt) alongside changes to the HTML. **Use with AI** copies the local Markdown file. Its shareable URL and starter prompt point to the public site.
- Keep scripts, images and fonts local. This copy has no visitor counters or tracking service. It saves the theme preference in the browser. The [benchmark data](../website/data/sweep_steps.csv) and broker metrics shown in the guide describe the software.

## Check the site

The [browser test](../scripts/test-website.mjs) uses the console's Playwright dependency with Node.js 24. It serves the site from local files under a simulated subpath and rejects unexpected network requests.

```sh
npm ci --prefix apps/console
apps/console/node_modules/.bin/playwright install chromium
node scripts/test-website.mjs
```

If Chromium is already installed, skip the browser download and run `CHROMIUM_PATH=/usr/bin/chromium node scripts/test-website.mjs` with its path.
