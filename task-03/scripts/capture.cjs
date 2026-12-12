const {chromium} = require('/work/tools/node_modules/playwright');
const fs = require('node:fs');

async function main() {
  const browser = await chromium.launch({headless: true});
  const context = await browser.newContext({viewport: {width: 1920, height: 1080}});
  const page = await context.newPage();
  const slugs = ['hadoop-1', 'hadoop-2', 'hadoop-3', 'clickhouse-1', 'clickhouse-2', 'clickhouse-3', 'redis-1', 'redis-2', 'redis-3'];

  for (const slug of slugs) {
    await page.goto(`file:///work/artifacts/${slug}.html`);
    await page.screenshot({path: `/work/screenshots/${slug}.png`, fullPage: true});
  }

  await context.close();

  if (process.argv.includes('--video')) {
    const recording = await browser.newContext({
      viewport: {width: 1920, height: 1080},
      recordVideo: {dir: '/work/artifacts/video-tmp', size: {width: 1920, height: 1080}},
    });
    const demo = await recording.newPage();

    for (const [part, duration] of [['hadoop', 14000], ['clickhouse', 16000], ['redis', 13000]]) {
      await demo.goto(`http://127.0.0.1:18888/${part}`);
      await demo.waitForFunction(() => !document.querySelector('#out').textContent.includes('Выполняется запрос'));
      await demo.waitForTimeout(duration);
    }

    const video = demo.video();

    await recording.close();
    await video.saveAs('/work/artifacts/demo.webm');
    fs.rmSync('/work/artifacts/video-tmp', {recursive: true, force: true});
  }

  await browser.close();
}

main().catch(error => {process.stderr.write(String(error)); process.exitCode = 1;});
