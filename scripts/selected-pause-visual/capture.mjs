import { chromium } from 'playwright';
import { mkdir, writeFile, readdir } from 'node:fs/promises';
import assert from 'node:assert/strict';

const out = 'visual-artifact';
await mkdir(out, { recursive: false });
const browser = await chromium.launch({ headless: true });
const manifest = { fixture: 'synthetic QueueScreen; no daemon', screenshots: [] };
let stage = 'initialization';
// Only fixed labels are logged: never include exception messages or page data.
let check = 'initialization';
try {
  for (const [size, width, height] of [['desktop', 1280, 900], ['narrow', 390, 844]]) {
    const context = await browser.newContext({ viewport: { width, height }, deviceScaleFactor: 1, reducedMotion: 'reduce', serviceWorkers: 'block' });
    let violations = 0;
    await context.route('**/*', async route => {
      const request = route.request();
      const url = new URL(request.url());
      const allowed = url.origin === 'http://127.0.0.1:1420' && request.method() === 'GET' &&
        (/^\/(scripts\/selected-pause-visual\/|src\/|node_modules\/|@vite\/|@id\/|@fs\/)/.test(url.pathname) || url.pathname === '/tokens.css');
      if (!allowed) { violations++; await route.abort(); } else await route.continue();
    });
    const page = await context.newPage();
    page.setDefaultTimeout(5000);
    let errors = 0;
    page.on('pageerror', () => errors++);
    await page.goto('http://127.0.0.1:1420/scripts/selected-pause-visual/', { waitUntil: 'networkidle', timeout: 20000 });
    const pause = page.locator('.select-actions button').first();
    const row = id => page.locator(`#queue-check-fixture-${id}`);
    const setState = state => page.evaluate(s => window.visualFixture.setState(s), state);
    const save = async name => {
      stage = `${size}-${name}`;
      check = 'network violations'; assert.equal(violations, 0);
      check = 'page errors'; assert.equal(errors, 0);
      check = 'read geometry';
      const geometry = await page.evaluate(() => {
        const d = document.documentElement, b = document.querySelector('.select-bar'), p = document.querySelector('.select-actions button');
        const r = b.getBoundingClientRect(), q = p.getBoundingClientRect();
        return { viewportWidth: innerWidth, documentWidth: d.scrollWidth, barWidth: Math.round(r.width), pauseWidth: Math.round(q.width), pauseHeight: Math.round(q.height), pauseDisabled: p.disabled, pauseLabel: p.getAttribute('aria-label'), pauseBusy: p.getAttribute('aria-busy') === 'true' };
      });
      check = 'viewport width'; assert.equal(geometry.viewportWidth, width);
      check = 'horizontal overflow'; assert.ok(geometry.documentWidth <= width, 'horizontal overflow');
      check = 'bar and pause geometry'; assert.ok(geometry.barWidth > 0 && geometry.barWidth <= width && geometry.pauseWidth > 0 && geometry.pauseHeight > 0);
      check = 'pause label format'; assert.match(geometry.pauseLabel, /^Pause [0-3] visible selected downloads$/);
      const file = `${size}-${name}.png`;
      check = 'screenshot';
      await page.screenshot({ path: `${out}/${file}`, fullPage: true, animations: 'disabled' });
      manifest.screenshots.push({ file, state: name, viewport: size, ...geometry });
    };
    stage = `${size}-empty`;
    check = 'empty row count'; assert.equal(await page.locator('.row-check').count(), 3);
    check = 'empty pause label'; assert.equal(await pause.getAttribute('aria-label'), 'Pause 0 visible selected downloads');
    check = 'empty pause disabled'; assert.equal(await pause.isDisabled(), true);
    check = 'empty calls'; assert.deepEqual(await page.evaluate(() => window.visualFixture.calls), []);
    await save('no-selection');
    check = 'select row a'; await row('a').check();
    check = 'select row b'; await row('b').check();
    check = 'selected pause label'; assert.equal(await pause.getAttribute('aria-label'), 'Pause 2 visible selected downloads');
    check = 'selected pause enabled'; assert.equal(await pause.isEnabled(), true);
    await save('selected');
    check = 'filter active'; await page.getByRole('button', { name: 'Show active downloads, 1 items' }).click();
    check = 'filtered row count'; assert.equal(await page.locator('.row-check').count(), 1);
    check = 'filtered row a checked'; assert.equal(await row('a').isChecked(), true);
    check = 'filtered pause label'; assert.equal(await pause.getAttribute('aria-label'), 'Pause 1 visible selected downloads');
    check = 'hidden selection notice'; assert.equal(await page.getByText('1 selected row is hidden by the current filter.', { exact: false }).count(), 1);
    await save('hidden-selection');
    check = 'click filtered pause'; await pause.click();
    check = 'visible-only pause targets'; assert.deepEqual(await page.evaluate(() => window.visualFixture.calls), [[{ id: 'fixture-a', addedAt: 101 }]]);
    check = 'restore all filter'; await page.getByRole('button', { name: 'Show all downloads, 3 items' }).click();
    check = 'hidden row b remains checked'; assert.equal(await row('b').isChecked(), true);
    check = 'set running'; await setState('running');
    check = 'running pause disabled'; assert.equal(await pause.isDisabled(), true);
    check = 'running pause busy'; assert.equal(await pause.getAttribute('aria-busy'), 'true');
    check = 'running pause text'; assert.equal(await pause.textContent().then(text => text?.trim()), 'Requesting…');
    check = 'running row disabled'; assert.equal(await row('a').isDisabled(), true);
    await save('running');
    check = 'set results'; await setState('results');
    const resultItems = page.locator('.selected-results li');
    check = 'result texts'; assert.deepEqual(await resultItems.allTextContents(), [
      'Request 1 — SYNTHETIC duplicate — Pause requested',
      'Request 2 — SYNTHETIC duplicate — Request unconfirmed; do not retry automatically',
      'Request 3 — SYNTHETIC third — Not attempted',
    ]);
    for (const [id, n, name, status, percent] of [
      ['a', 1, 'SYNTHETIC duplicate', 'active', 25],
      ['b', 2, 'SYNTHETIC duplicate', 'queued', 0],
      ['c', 3, 'SYNTHETIC third', 'paused', 50],
    ]) {
      check = `result ordinal ${n}`;
      assert.equal(await page.locator(`#queue-check-fixture-${id} + button`).getAttribute('aria-label'),
        `Inspect ${name}, status ${status}, ${percent} percent, Request ${n}`);
    }
    await save('results');
    check = 'set previous connection'; await setState('previous');
    check = 'previous connection notice'; assert.equal(await page.getByText('Previous connection pause request results', { exact: false }).count(), 1);
    check = 'previous connection ordinals'; assert.equal(await page.locator('.request-ordinal').count(), 0);
    check = 'previous connection invisible rows'; assert.equal(await page.getByText('Captured row is not currently visible', { exact: false }).count(), 3);
    await save('previous-connection');
    check = 'set unavailable'; await setState('unavailable');
    check = 'unavailable pause disabled'; assert.equal(await pause.isDisabled(), true);
    check = 'unavailable epoch notice'; assert.equal(await page.getByText('Selected Pause requires a current queue snapshot with a connection epoch.', { exact: false }).count(), 1);
    await save('epoch-unavailable');
    check = 'final call count'; assert.equal(await page.evaluate(() => window.visualFixture.calls.length), 1);
    check = 'final network violations'; assert.equal(violations, 0);
    check = 'final page errors'; assert.equal(errors, 0);
    await context.close();
  }
  check = 'screenshot count'; assert.equal(manifest.screenshots.length, 14);
  await writeFile(`${out}/manifest.json`, JSON.stringify(manifest, null, 2) + '\n');
  const names = (await readdir(out)).sort();
  check = 'artifact names'; assert.deepEqual(names, ['manifest.json', ...manifest.screenshots.map(x => x.file)].sort());
  console.log('Synthetic visual checks passed: 14 screenshots and manifest.');
} catch {
  console.error(`Synthetic visual checks failed at ${stage}; check: ${check}.`);
  process.exitCode = 1;
} finally {
  await browser.close();
}
