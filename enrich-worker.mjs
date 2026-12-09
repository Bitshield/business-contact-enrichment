import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';

// Standalone, self-contained version of the enrichment crawler (no
// dependency on the main app's build) for running as parallel GitHub
// Actions matrix jobs, one per data shard.

const SHARD_FILE = process.env.SHARD_FILE;
const OUTPUT_FILE = process.env.OUTPUT_FILE;
if (!SHARD_FILE || !OUTPUT_FILE) {
  console.error('SHARD_FILE and OUTPUT_FILE env vars are required');
  process.exit(1);
}

const CONCURRENCY = Number(process.env.ENRICH_CONCURRENCY || 40);
const FETCH_TIMEOUT_MS = 12_000;
const MAX_PAGES_PER_BUSINESS = 10;
const USER_AGENT = 'Mozilla/5.0 (compatible; LoopDiscoveryBot/1.0; +newsletter discovery contact lookup)';
// Stop picking up new work after this many minutes so there's time left in
// the job to flush output and let the workflow commit it before GitHub's
// 6-hour hard job limit kills the runner mid-write.
const TIME_BUDGET_MS = Number(process.env.TIME_BUDGET_MINUTES || 330) * 60_000;
const startTime = Date.now();

process.on('unhandledRejection', (reason) => console.log(`[FATAL] unhandledRejection: ${reason?.stack ?? reason}`));
process.on('uncaughtException', (err) => console.log(`[FATAL] uncaughtException: ${err?.stack ?? err}`));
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

const META_REFRESH_PATTERN = /<meta[^>]+http-equiv=["']?refresh["']?[^>]*content=["']?[^"'>]*url=([^"'>\s]+)/i;

async function fetchOnce(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    const response = await fetch(url, { signal: controller.signal, redirect: 'follow', headers: { 'User-Agent': USER_AGENT } });
    if (!response.ok) return undefined;
    const html = await response.text();
    return { html, finalUrl: response.url || url };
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

async function crawlBusiness(websiteUrl) {
  let base;
  try { base = new URL(websiteUrl); } catch { return {}; }

  const result = {};
  const visited = new Set();
  const queue = [base.toString()];

  while (queue.length > 0 && visited.size < MAX_PAGES_PER_BUSINESS) {
    const next = queue.shift();
    if (visited.has(next)) continue;
    visited.add(next);

    const page = await fetchPage(next);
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
      for (const path of FIXED_PATHS) {
        try { queue.push(new URL(path, pageBase).toString()); } catch { /* skip */ }
      }
    }
  }
  return result;
}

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

  const input = readline.createInterface({ input: fs.createReadStream(SHARD_FILE), crlfDelay: Infinity });
  const iterator = input[Symbol.asyncIterator]();
  let headerSkipped = false;
  let timeUp = false;

  let processed = 0, emailsFound = 0, phonesFound = 0, socialsFound = 0, errors = 0;
  const t0 = Date.now();

  async function nextCandidate() {
    while (true) {
      if (Date.now() - startTime > TIME_BUDGET_MS) { timeUp = true; return undefined; }
      const { value: line, done } = await iterator.next();
      if (done) return undefined;
      if (!headerSkipped) { headerSkipped = true; continue; }
      if (!line) continue;
      const [fsqPlaceId, website] = parseCsvLine(line);
      if (alreadyDone.has(fsqPlaceId)) continue;
      return { fsqPlaceId, website };
    }
  }

  async function worker() {
    while (true) {
      const candidate = await nextCandidate();
      if (!candidate) return;
      const { fsqPlaceId, website } = candidate;

      let info = {};
      try {
        info = await crawlBusinessDeduped(website);
      } catch (err) {
        errors++;
        console.log(`[ERROR] ${shortDomain(website)} -> ${err?.message ?? err}`);
      }

      processed++;
      if (info.email) emailsFound++;
      if (info.phone) phonesFound++;
      if (info.facebook || info.instagram || info.tiktok || info.linkedin || info.twitter) socialsFound++;

      out.write([
        csvField(fsqPlaceId), csvField(info.email ?? ''), csvField(info.phone ?? ''),
        csvField(info.facebook ?? ''), csvField(info.instagram ?? ''), csvField(info.tiktok ?? ''),
        csvField(info.linkedin ?? ''), csvField(info.twitter ?? ''),
      ].join(',') + '\n');

      if (processed % 2000 === 0) {
        const elapsedMin = (Date.now() - t0) / 60000;
        console.log(
          `--- progress: ${processed.toLocaleString()} processed | ${emailsFound.toLocaleString()} emails | ` +
          `${phonesFound.toLocaleString()} phones | ${socialsFound.toLocaleString()} w/social | ${errors.toLocaleString()} errors | ` +
          `${(processed / elapsedMin).toFixed(0)}/min | ${elapsedMin.toFixed(1)}m elapsed ---`,
        );
      }
    }
  }

  console.log(`Starting shard crawl: file=${SHARD_FILE} concurrency=${CONCURRENCY} time_budget=${(TIME_BUDGET_MS / 60000).toFixed(0)}m`);
  await Promise.all(Array.from({ length: CONCURRENCY }, worker));

  out.end();
  console.log(`DONE: timeUp=${timeUp} processed=${processed} emailsFound=${emailsFound} phonesFound=${phonesFound} socialsFound=${socialsFound} errors=${errors}`);
}

main()
  .then(() => console.log('[main] resolved normally'))
  .catch((err) => {
    console.log(`[FATAL] main() rejected: ${err?.stack ?? err}`);
    process.exitCode = 1;
  });
