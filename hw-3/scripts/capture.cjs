// npm install --prefix /tmp/hw3-capture playwright@1.52.0
// NODE_PATH=/tmp/hw3-capture/node_modules node scripts/capture.cjs
const { chromium } = require('playwright');
const path = require('node:path');
const fs = require('node:fs/promises');
const { pathToFileURL } = require('node:url');

async function main() {
  const evidence = path.resolve(__dirname, '../evidence');
  const recording = !process.argv.includes('--screenshots-only');
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_PATH || undefined,
    headless: true,
  });

  try {
    const context = await browser.newContext({
      viewport: { width: 1440, height: 1000 },
      ...(recording ? { recordVideo: { dir: evidence, size: { width: 1440, height: 1000 } } } : {}),
    });
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(pathToFileURL(path.join(evidence, 'report.html')).href);

    const ids = await page.locator('section').evaluateAll(sections => sections.map(section => section.id));
    for (const id of ids) {
      await page.evaluate(id => { location.hash = id; }, id);
      await page.locator(`#${id}.active`).waitFor();
      await page.screenshot({ path: path.join(evidence, `${id}.png`), fullPage: true });
      const height = await page.evaluate(() => document.documentElement.scrollHeight);
      if (height > 1000) throw new Error(`${id} overflows video viewport: ${height}`);
      if (recording) await page.waitForTimeout(5800);
    }
    if (errors.length) throw new Error(errors.join('\n'));

    const video = page.video();
    await context.close();
    if (recording) {
      await video.saveAs(path.join(evidence, 'screencast.webm'));
      await fs.unlink(await video.path());
    }
    console.log(recording ? 'Saved 9 screenshots and a ~53-second screencast.' : 'Saved 9 screenshots.');
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
