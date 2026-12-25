import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';
import puppeteer from 'puppeteer';

// Standalone, self-contained version of the enrichment crawler (no
// dependency on the main app's build) for running as parallel GitHub
// Actions matrix jobs, one per data shard.
//
// Two passes:
//  1. Fast plain-fetch pass (all candidates, high concurrency).
//  2. Headless-browser fallback, ONLY for sites pass 1 detected as an
//     empty JS-rendered shell (React/Next/Vue/etc) with no email/phone
//     found — far fewer sites, so low concurrency there is fine.

const SHARD_FILE = process.env.SHARD_FILE;
const OUTPUT_FILE = process.env.OUTPUT_FILE;
if (!SHARD_FILE || !OUTPUT_FILE) {
  console.error('SHARD_FILE and OUTPUT_FILE env vars are required');
  process.exit(1);
}

const CONCURRENCY = Number(process.env.ENRICH_CONCURRENCY || 40);
const HEADLESS_CONCURRENCY = Number(process.env.HEADLESS_CONCURRENCY || 5);
const FETCH_TIMEOUT_MS = 12_000;
const HEADLESS_TIMEOUT_MS = 20_000;
const MAX_PAGES_PER_BUSINESS = 10;
const HEADLESS_MAX_PAGES_PER_BUSINESS = 4;
// Generous upper bound on one business's total processing time (up to 10
// pages, each individually capped well under this) -- anything past this is
// almost certainly hung, not legitimately slow.
const PER_BUSINESS_TIMEOUT_MS = 180_000;
// Safety-net cap on the pass-1 -> pass-2 handoff queue, independent of how
// well the shell-detection heuristic performs on real data (see the
// fastWorker loop below).
const MAX_HEADLESS_QUEUE = Number(process.env.MAX_HEADLESS_QUEUE || 100_000);
const USER_AGENT = 'Mozilla/5.0 (compatible; LoopDiscoveryBot/1.0; +newsletter discovery contact lookup)';
// Stop picking up new work after this many minutes so there's time left in
// the job to flush output and let the workflow commit it before GitHub's
// 6-hour hard job limit kills the runner mid-write.
const TIME_BUDGET_MS = Number(process.env.TIME_BUDGET_MINUTES || 320) * 60_000;
const startTime = Date.now();
function timeLeft() { return TIME_BUDGET_MS - (Date.now() - startTime); }

// Explicit process.exit() in all three handlers below is deliberate and
// load-bearing, not cleanup -- confirmed live that `process.exitCode = 1`
// alone does NOT terminate the process while the heartbeat setInterval
// (never cleared) keeps the event loop alive: a single rejected worker
// inside Promise.all turned main() into a silent "zombie" that stayed
// alive logging heartbeats for 3+ hours, never restarting, never
// committing, until the job's own hard timeout eventually killed it from
// outside. The whole self-restart mitigation depends on the process
// actually exiting on any fatal error.
process.on('unhandledRejection', (reason) => {
  console.log(`[FATAL] unhandledRejection: ${reason?.stack ?? reason}`);
  process.exit(1);
});
process.on('uncaughtException', (err) => {
  console.log(`[FATAL] uncaughtException: ${err?.stack ?? err}`);
  process.exit(1);
});
setInterval(() => console.log(`[heartbeat] alive, pid=${process.pid}, elapsed=${((Date.now() - startTime) / 60000).toFixed(1)}m`), 30_000);

// ---- email extraction (inlined from backend/app scraped-csv.ts) ----

const EMAIL_PATTERN = /[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}/gi;
const NON_EMAIL_EXTENSIONS = new Set(['jpg', 'jpeg', 'png', 'gif', 'svg', 'webp', 'bmp', 'ico', 'pdf', 'css', 'js', 'json', 'xml', 'mp4', 'mp3', 'woff', 'woff2', 'ttf', 'eot']);
const PLACEHOLDER_EMAILS = new Set(['user@domain.com', 'name@domain.com', 'your@email.com', 'email@example.com', 'test@test.com', 'someone@example.com']);

function isRealLookingEmail(candidate) {
  const lower = candidate.toLowerCase();
  if (PLACEHOLDER_EMAILS.has(lower)) return false;
  const domain = lower.slice(lower.indexOf('@') + 1);
  if (domain === 'example.com' || domain === 'example.org' || domain === 'example.net') return false;
  const tld = domain.slice(domain.lastIndexOf('.') + 1);
  return !NON_EMAIL_EXTENSIONS.has(tld);
}
function firstEmail(raw) {
  const candidates = raw.match(EMAIL_PATTERN) ?? [];
  return candidates.find(isRealLookingEmail);
}

// ---- extraction ----

const MAILTO_PATTERN = /mailto:([^"'?\s>]+)/gi;
const TEL_HREF_PATTERN = /tel:([+\d][\d\s().-]{5,}\d)/gi;
const LABELED_PHONE_PATTERN = /(?:phone|tel|telephone|mobile|call|contact|number|هاتف|تلفون|موبايل)[^\d+]{0,40}(\+?\d[\d\s().-]{5,}\d)/gi;

const SOCIAL_PATTERNS = {
  facebook: /https?:\/\/(?:www\.)?facebook\.com\/(?!tr\b|plugins\/|sharer|dialog\/|l\.php|ads\/|policies\/|help\/|privacy\/|legal\/)[A-Za-z0-9_.\-/]+/i,
  instagram: /https?:\/\/(?:www\.)?instagram\.com\/(?!p\/|explore\/|accounts\/|embed)[A-Za-z0-9_.\-/]+/i,
  tiktok: /https?:\/\/(?:www\.)?tiktok\.com\/(?!embed)[A-Za-z0-9_.@\-/]+/i,
  linkedin: /https?:\/\/(?:www\.)?linkedin\.com\/(?!sharing\/|shareArticle)[A-Za-z0-9_.\-/]+/i,
  twitter: /https?:\/\/(?:www\.)?(?:twitter\.com|x\.com)\/(?!intent\/|share\b|i\/)[A-Za-z0-9_.\-/]+/i,
};

function isPlausiblePhone(raw) {
  const digits = raw.replace(/\D/g, '');
  return digits.length >= 7 && digits.length <= 15;
}
function normalizePhone(raw) {
  const hasPlus = raw.trim().startsWith('+');
  const digits = raw.replace(/\D/g, '');
  return hasPlus ? `+${digits}` : digits;
}

function extractFromHtml(html) {
  const result = {};
  const mailtoCandidates = [...html.matchAll(MAILTO_PATTERN)].map((m) => {
    try { return decodeURIComponent(m[1]); } catch { return m[1]; }
  });
  result.email = mailtoCandidates.find(isRealLookingEmail) ?? firstEmail(html);

  const telCandidates = [...html.matchAll(TEL_HREF_PATTERN)].map((m) => m[1]);
  const fromTel = telCandidates.find(isPlausiblePhone);
  if (fromTel) {
    result.phone = normalizePhone(fromTel);
  } else {
    const labeled = [...html.matchAll(LABELED_PHONE_PATTERN)].map((m) => m[1]);
    const fromLabel = labeled.find(isPlausiblePhone);
    if (fromLabel) result.phone = normalizePhone(fromLabel);
  }

  for (const [key, pattern] of Object.entries(SOCIAL_PATTERNS)) {
    const match = html.match(pattern);
    if (match) result[key] = match[0];
  }
  return result;
}

const LINK_PATTERN = /<a\s[^>]*href=["']([^"'#][^"']*)["'][^>]*>(.*?)<\/a>/gis;
const CONTACT_WORDS = /contact|about|connect|reach|support|get in touch|اتصل|تواصل/i;
const FIXED_PATHS = ['/contact', '/contact-us', '/contact.html', '/about', '/about-us', '/ar/contact', '/en/contact'];

function discoverCandidateLinks(html, baseUrl) {
  const found = [];
  for (const match of html.matchAll(LINK_PATTERN)) {
    const href = match[1];
    const text = match[2].replace(/<[^>]+>/g, ' ');
    if (!CONTACT_WORDS.test(href) && !CONTACT_WORDS.test(text)) continue;
    try {
      const resolved = new URL(href, baseUrl);
      if (resolved.hostname === baseUrl.hostname) found.push(resolved.toString());
    } catch { continue; }
  }
  return [...new Set(found)];
}

// Detects an empty client-side-rendered shell (React/Next/Vue/Angular/etc):
// almost no visible text, but telltale framework mount-point markers —
// plain fetch() never runs the JavaScript that would fill this in.
//
// `id="root"` / `id="app"` alone are NOT in here even though both
// frameworks use them — those two id names are extremely generic
// (countless ordinary, non-SPA pages happen to use the same id for an
// unrelated div), and including them caused a huge false-positive rate
// confirmed live: on the first real run, so many pages got incorrectly
// queued for the headless pass that the in-memory queue itself caused
// shards 00 and 02 to crash with "JavaScript heap out of memory" before
// pass 1 even finished. Every pattern below is specific enough to a real
// JS framework that a false match is very unlikely.
const JS_SHELL_MARKERS = /__NEXT_DATA__|__NUXT__|ng-version=|data-reactroot|data-v-app|window\.__remixContext|__sveltekit/i;
function looksLikeJsShell(html) {
  const text = html
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  return text.length < 200 && JS_SHELL_MARKERS.test(html);
}

const META_REFRESH_PATTERN = /<meta[^>]+http-equiv=["']?refresh["']?[^>]*content=["']?[^"'>]*url=([^"'>\s]+)/i;

// Caps worst-case regex/extraction time on a single page regardless of how
// large or pathological it is.
const MAX_HTML_LEN = 600_000;

async function fetchOnce(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    // controller.abort() is supposed to bound this whole try block on its
    // own, but an abort firing mid-body-read has historically been
    // unreliable in some fetch/undici releases (the signal doesn't always
    // propagate into an in-progress response.text() read) -- the same class
    // of bug as puppeteer.launch() above, where an internal timeout
    // mechanism can silently fail to fire. Racing the whole operation
    // against an independent external timer (withTimeout, defined below --
    // hoisted, so usable here) means a hang here can never block a worker
    // forever even if that's exactly what turns out to be happening. This
    // single await, 40-wide via fastWorker's concurrency, is the only one in
    // the whole pass-1 path with no OTHER guard -- pass 1 never touches
    // puppeteer, so it's the prime suspect for a stall that previously
    // looked identical to the (separately fixed) puppeteer.launch() hang.
    const page = await withTimeout((async () => {
      const response = await fetch(url, { signal: controller.signal, redirect: 'follow', headers: { 'User-Agent': USER_AGENT } });
      if (!response.ok) return undefined;
      const html = await response.text();
      return { html, finalUrl: response.url || url };
    })(), FETCH_TIMEOUT_MS + 5_000, `fetch ${url}`);
    if (!page) return undefined;
    return page.html.length > MAX_HTML_LEN ? { ...page, html: page.html.slice(0, MAX_HTML_LEN) } : page;
  } catch {
    return undefined;
  } finally {
    clearTimeout(timer);
  }
}

async function fetchPage(url, depth = 0) {
  const page = await fetchOnce(url);
  if (!page) return undefined;
  if (depth >= 3) return page;
  const match = page.html.match(META_REFRESH_PATTERN);
  if (!match) return page;
  try {
    const target = new URL(match[1].replace(/&amp;/g, '&'), page.finalUrl).toString();
    if (target === page.finalUrl) return page;
    return (await fetchPage(target, depth + 1)) ?? page;
  } catch {
    return page;
  }
}

/** Pass 1: plain fetch. Returns the contact info found plus whether the homepage looked like an empty JS shell (signal to try pass 2). */
async function crawlBusiness(websiteUrl) {
  let base;
  try { base = new URL(websiteUrl); } catch { return { result: {}, shellDetected: false }; }

  const result = {};
  const visited = new Set();
  const queue = [base.toString()];
  let shellDetected = false;

  while (queue.length > 0 && visited.size < MAX_PAGES_PER_BUSINESS) {
    const next = queue.shift();
    if (visited.has(next)) continue;
    visited.add(next);

    const page = await fetchPage(next);
    if (!page) continue;

    if (visited.size === 1 && looksLikeJsShell(page.html)) shellDetected = true;

    const pageBase = new URL(page.finalUrl);
    const info = extractFromHtml(page.html);
    result.email ??= info.email;
    result.phone ??= info.phone;
    result.facebook ??= info.facebook;
    result.instagram ??= info.instagram;
    result.tiktok ??= info.tiktok;
    result.linkedin ??= info.linkedin;
    result.twitter ??= info.twitter;

    if (result.email && result.phone) break;

    if (visited.size === 1) {
      for (const link of discoverCandidateLinks(page.html, pageBase)) {
        if (!visited.has(link)) queue.push(link);
      }
      for (const path_ of FIXED_PATHS) {
        try { queue.push(new URL(path_, pageBase).toString()); } catch { /* skip */ }
      }
    }
  }
  return { result, shellDetected };
}

// ---- pass 2: headless browser fallback, only for JS-shell sites ----

// puppeteer.launch() itself had no timeout -- if it ever hangs instead of
// resolving/rejecting (sandbox/resource issue on the runner, a zombie
// Chromium holding a lock, etc.), every headless worker awaiting
// getBrowser() blocks forever with it, and since that's a plain await (not
// a per-request fetch/goto call, which already have their own timeouts
// above), nothing in this file would ever notice or recover -- the process
// just sits there past its TIME_BUDGET_MS with no new output, looking
// exactly like a hang from the outside (confirmed: this is the one unguarded
// wait left in the whole crawl path). Racing it against a hard timeout turns
// that into an ordinary rejection, which renderOnce()'s existing try/catch
// below already handles like any other failed render.
const BROWSER_LAUNCH_TIMEOUT_MS = 30_000;

function withTimeout(promise, ms, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

let browserPromise;
function getBrowser() {
  browserPromise ??= withTimeout(
    puppeteer.launch({
      headless: true,
      args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--disable-gpu'],
    }),
    BROWSER_LAUNCH_TIMEOUT_MS,
    'puppeteer.launch()',
  ).catch((err) => {
    browserPromise = undefined; // don't cache a rejected launch forever -- let the next call retry
    throw err;
  });
  return browserPromise;
}

async function renderOnce(url) {
  let page;
  try {
    const browser = await getBrowser();
    // browser.newPage() and page.content() have no timeout of their own
    // (unlike page.goto(), which takes one explicitly) -- same defense as
    // fetchOnce above, in case the browser process itself is in a wedged
    // state.
    page = await withTimeout(browser.newPage(), BROWSER_LAUNCH_TIMEOUT_MS, 'browser.newPage()');
    await page.setUserAgent(USER_AGENT);
    await page.setRequestInterception(true);
    page.on('request', (req) => {
      // Images/fonts/media don't affect contact-info extraction and only slow the render down.
      if (['image', 'font', 'media'].includes(req.resourceType())) req.abort();
      else req.continue();
    });
    await withTimeout(
      page.goto(url, { waitUntil: 'networkidle2', timeout: HEADLESS_TIMEOUT_MS }),
      HEADLESS_TIMEOUT_MS + 10_000,
      'page.goto()',
    );
    const html = await withTimeout(page.content(), 15_000, 'page.content()');
    return { html: html.length > MAX_HTML_LEN ? html.slice(0, MAX_HTML_LEN) : html, finalUrl: page.url() };
  } catch {
    return undefined;
  } finally {
    if (page) await withTimeout(page.close(), 15_000, 'page.close()').catch(() => {});
  }
}

/** Pass 2: real headless Chrome render for sites pass 1 flagged as an empty JS shell. Homepage plus a couple of discovered contact links, same extraction logic as pass 1 applied to the RENDERED html. */
async function crawlBusinessHeadless(websiteUrl, partial) {
  let base;
  try { base = new URL(websiteUrl); } catch { return partial; }

  const result = { ...partial };
  const visited = new Set();
  const queue = [base.toString()];

  while (queue.length > 0 && visited.size < HEADLESS_MAX_PAGES_PER_BUSINESS) {
    const next = queue.shift();
    if (visited.has(next)) continue;
    visited.add(next);

    const page = await renderOnce(next);
    if (!page) continue;

    const pageBase = new URL(page.finalUrl);
    const info = extractFromHtml(page.html);
    result.email ??= info.email;
    result.phone ??= info.phone;
    result.facebook ??= info.facebook;
    result.instagram ??= info.instagram;
    result.tiktok ??= info.tiktok;
    result.linkedin ??= info.linkedin;
    result.twitter ??= info.twitter;

    if (result.email && result.phone) break;

    if (visited.size === 1) {
      for (const link of discoverCandidateLinks(page.html, pageBase)) {
        if (!visited.has(link)) queue.push(link);
      }
    }
  }
  return result;
}

// ---- in-flight de-dup + per-process result cache, keyed by the FULL URL ----

const resultCache = new Map();
const inFlightByUrl = new Map();

async function crawlBusinessDeduped(websiteUrl) {
  let key;
  try { key = new URL(websiteUrl).toString(); } catch { return crawlBusiness(websiteUrl); }
  if (resultCache.has(key)) return resultCache.get(key);
  if (inFlightByUrl.has(key)) return inFlightByUrl.get(key);
  if (resultCache.size > 500_000) resultCache.clear();

  const promise = crawlBusiness(websiteUrl).then((result) => {
    resultCache.set(key, result);
    return result;
  }).finally(() => inFlightByUrl.delete(key));

  inFlightByUrl.set(key, promise);
  return promise;
}

// ---- CSV plumbing ----

function parseCsvLine(line) {
  const fields = [];
  let cur = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (inQuotes) {
      if (c === '"') {
        if (line[i + 1] === '"') { cur += '"'; i++; }
        else inQuotes = false;
      } else cur += c;
    } else if (c === '"') inQuotes = true;
    else if (c === ',') { fields.push(cur); cur = ''; }
    else cur += c;
  }
  fields.push(cur);
  return fields;
}

function csvField(value) {
  if (value == null) return '';
  const s = String(value);
  return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
}

function shortDomain(url) {
  try { return new URL(url).hostname.replace(/^www\./, ''); } catch { return url.slice(0, 40); }
}

const OUTPUT_HEADER = 'fsq_place_id,found_email,found_phone,found_facebook,found_instagram,found_tiktok,found_linkedin,found_twitter';

function writeRow(out, fsqPlaceId, info) {
  out.write([
    csvField(fsqPlaceId), csvField(info.email ?? ''), csvField(info.phone ?? ''),
    csvField(info.facebook ?? ''), csvField(info.instagram ?? ''), csvField(info.tiktok ?? ''),
    csvField(info.linkedin ?? ''), csvField(info.twitter ?? ''),
  ].join(',') + '\n');
}

async function main() {
  const alreadyDone = new Set();
  if (fs.existsSync(OUTPUT_FILE)) {
    const rl = readline.createInterface({ input: fs.createReadStream(OUTPUT_FILE), crlfDelay: Infinity });
    let first = true;
    for await (const line of rl) {
      if (first) { first = false; continue; }
      const id = line.split(',')[0];
      if (id) alreadyDone.add(id);
    }
    console.log(`Resuming: ${alreadyDone.size.toLocaleString()} already processed in this shard, skipping those.`);
  }

  const outFresh = !fs.existsSync(OUTPUT_FILE);
  fs.mkdirSync(path.dirname(OUTPUT_FILE), { recursive: true });
  const out = fs.createWriteStream(OUTPUT_FILE, { flags: 'a' });
  if (outFresh) out.write(OUTPUT_HEADER + '\n');

  // Absolute last-resort watchdog: every hang found so far
  // (puppeteer.launch(), then fetch/AbortController) turned out to be a
  // DIFFERENT unguarded spot each time, and pass 2's own per-business cost
  // (up to ~6min worst case across newPage/goto/content/close, serialized
  // HEADLESS_CONCURRENCY-wide over however many sites got queued) isn't
  // tightly bounded against TIME_BUDGET_MS the way pass 1 is. Rather than
  // keep whack-a-moling the next one, this guarantees the process exits --
  // and therefore gets a chance to commit whatever's already been written
  // -- no matter what turns out to be stuck, known or not-yet-discovered.
  const HARD_DEADLINE_MS = TIME_BUDGET_MS + 10 * 60_000;
  setTimeout(() => {
    console.log(`[WATCHDOG] hard deadline (${(HARD_DEADLINE_MS / 60000).toFixed(0)}m) exceeded -- forcing exit so this cycle's progress still gets committed`);
    out.end(() => process.exit(0));
    setTimeout(() => process.exit(0), 5_000);
  }, HARD_DEADLINE_MS);

  const input = readline.createInterface({ input: fs.createReadStream(SHARD_FILE), crlfDelay: Infinity });
  const iterator = input[Symbol.asyncIterator]();
  let headerSkipped = false;

  let processed = 0, emailsFound = 0, phonesFound = 0, socialsFound = 0, errors = 0;
  let shellsQueued = 0, shellsRecovered = 0;
  const t0 = Date.now();
  const needsHeadless = [];
  // Set only when the input CSV itself ran out (every row either processed
  // this run or already in alreadyDone) -- as opposed to nextCandidate()
  // returning undefined because the time budget ran out, which leaves this
  // false. This is the one reliable signal that there's truly nothing left
  // in this shard, as opposed to just nothing left in THIS 35-minute cycle.
  let inputExhausted = false;

  async function nextCandidate() {
    while (true) {
      if (timeLeft() <= 0) return undefined;
      const { value: line, done } = await iterator.next();
      if (done) { inputExhausted = true; return undefined; }
      if (!headerSkipped) { headerSkipped = true; continue; }
      if (!line) continue;
      const [fsqPlaceId, website] = parseCsvLine(line);
      if (alreadyDone.has(fsqPlaceId)) continue;
      return { fsqPlaceId, website };
    }
  }

  async function fastWorker() {
    while (true) {
      const candidate = await nextCandidate();
      if (!candidate) return;
      const { fsqPlaceId, website } = candidate;

      let info = {};
      let shellDetected = false;
      try {
        // Final backstop: every individual await inside crawlBusiness is
        // already bounded above, but this catches anything still unbounded
        // that hasn't been found yet -- one stuck candidate must never be
        // able to wedge all 40 workers again the way 00/17/r00-r19 did.
        const r = await withTimeout(crawlBusinessDeduped(website), PER_BUSINESS_TIMEOUT_MS, `crawlBusiness ${shortDomain(website)}`);
        info = r.result;
        shellDetected = r.shellDetected;
      } catch (err) {
        errors++;
        console.log(`[ERROR] ${shortDomain(website)} -> ${err?.message ?? err}`);
      }

      // Hard cap as a safety net on top of the tightened heuristic above —
      // whatever the false-positive rate turns out to be on real-world
      // data, this bounds memory instead of trusting the detector alone
      // (that trust is exactly what crashed shards 00/02's first run).
      // Past the cap, a shell-flagged site just keeps its pass-1 partial
      // result instead of queuing for pass 2.
      if (shellDetected && !(info.email && info.phone) && needsHeadless.length < MAX_HEADLESS_QUEUE) {
        shellsQueued++;
        needsHeadless.push({ fsqPlaceId, website, info });
        continue; // written later, after pass 2
      }

      processed++;
      if (info.email) emailsFound++;
      if (info.phone) phonesFound++;
      if (info.facebook || info.instagram || info.tiktok || info.linkedin || info.twitter) socialsFound++;
      writeRow(out, fsqPlaceId, info);

      if (processed % 2000 === 0) {
        const elapsedMin = (Date.now() - t0) / 60000;
        console.log(
          `--- pass1 progress: ${processed.toLocaleString()} done | ${emailsFound.toLocaleString()} emails | ` +
          `${phonesFound.toLocaleString()} phones | ${socialsFound.toLocaleString()} w/social | ${shellsQueued.toLocaleString()} queued for headless | ` +
          `${errors.toLocaleString()} errors | ${(processed / elapsedMin).toFixed(0)}/min | ${elapsedMin.toFixed(1)}m elapsed ---`,
        );
      }
    }
  }

  console.log(`Starting shard crawl (pass 1: plain fetch): file=${SHARD_FILE} concurrency=${CONCURRENCY} time_budget=${(TIME_BUDGET_MS / 60000).toFixed(0)}m`);
  await Promise.all(Array.from({ length: CONCURRENCY }, fastWorker));
  console.log(`Pass 1 done: processed=${processed} queued_for_headless=${shellsQueued} time_left=${(timeLeft() / 60000).toFixed(1)}m`);

  // Pass 2: headless render, only for JS-shell sites, only if time remains.
  if (needsHeadless.length > 0 && timeLeft() > 60_000) {
    console.log(`Starting pass 2 (headless browser) for ${needsHeadless.length.toLocaleString()} JS-shell sites, concurrency=${HEADLESS_CONCURRENCY}...`);
    let headlessIdx = 0;
    async function headlessWorker() {
      while (true) {
        if (timeLeft() <= 30_000) return;
        const i = headlessIdx++;
        if (i >= needsHeadless.length) return;
        const { fsqPlaceId, website, info: partial } = needsHeadless[i];

        let info = partial;
        try {
          info = await crawlBusinessHeadless(website, partial);
          if (info.email || info.phone) shellsRecovered++;
        } catch (err) {
          errors++;
          console.log(`[ERROR headless] ${shortDomain(website)} -> ${err?.message ?? err}`);
        }

        processed++;
        if (info.email) emailsFound++;
        if (info.phone) phonesFound++;
        if (info.facebook || info.instagram || info.tiktok || info.linkedin || info.twitter) socialsFound++;
        writeRow(out, fsqPlaceId, info);

        if ((i + 1) % 200 === 0) {
          console.log(`--- pass2 progress: ${i + 1}/${needsHeadless.length} | ${shellsRecovered.toLocaleString()} recovered | time_left=${(timeLeft() / 60000).toFixed(1)}m ---`);
        }
      }
    }
    await Promise.all(Array.from({ length: HEADLESS_CONCURRENCY }, headlessWorker));

    // Anything left unprocessed (ran out of time) still needs a row written
    // so it isn't silently dropped -- falls back to its pass-1 partial info.
    for (let i = headlessIdx; i < needsHeadless.length; i++) {
      const { fsqPlaceId, info } = needsHeadless[i];
      processed++;
      writeRow(out, fsqPlaceId, info);
    }
  } else {
    for (const { fsqPlaceId, info } of needsHeadless) {
      processed++;
      writeRow(out, fsqPlaceId, info);
    }
  }

  if (browserPromise) await (await browserPromise).close().catch(() => {});
  out.end();
  console.log(`DONE: processed=${processed} emailsFound=${emailsFound} phonesFound=${phonesFound} socialsFound=${socialsFound} shellsQueued=${shellsQueued} shellsRecovered=${shellsRecovered} errors=${errors}`);
  return inputExhausted;
}

// Exit code 42 (vs. the ordinary 0) tells the workflow's restart loop this
// shard is actually fully done, not just out of time for this cycle -- see
// enrich.yml, which `break`s on it instead of burning its remaining budget
// re-reading an already-finished shard every ~35 minutes until the job's
// own 355-minute timeout (confirmed live: shards 03/05/19 etc. kept doing
// exactly that for days after they'd already finished).
const SHARD_COMPLETE_EXIT_CODE = 42;

main()
  .then((shardComplete) => {
    console.log('[main] resolved normally' + (shardComplete ? ' (shard fully processed)' : ''));
    process.exit(shardComplete ? SHARD_COMPLETE_EXIT_CODE : 0);
  })
  .catch((err) => {
    console.log(`[FATAL] main() rejected: ${err?.stack ?? err}`);
    process.exit(1);
  });
