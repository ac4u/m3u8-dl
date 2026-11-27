'use strict';
// HLS helpers: playlist parsing, safe fetching, and ordered segment download.
const fs = require('node:fs');
const dns = require('node:dns/promises');
const net = require('node:net');
const crypto = require('node:crypto');
const { once } = require('node:events');

const ALLOW_PRIVATE = process.env.ALLOW_PRIVATE === '1';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------- SSRF guard ----------

function isPrivateIp(ip) {
    if (net.isIPv6(ip)) {
        const l = ip.toLowerCase();
        if (l.startsWith('::ffff:')) {
            const v4 = l.slice(7);
            return net.isIPv4(v4) ? isPrivateIp(v4) : true;
        }
        return l === '::1' || l === '::' || /^f[cd]/.test(l) || /^fe[89ab]/.test(l);
    }
    const [a, b] = ip.split('.').map(Number);
    return (
        a === 0 || a === 10 || a === 127 ||
        (a === 169 && b === 254) ||
        (a === 172 && b >= 16 && b <= 31) ||
        (a === 192 && b === 168) ||
        (a === 100 && b >= 64 && b <= 127)
    );
}

const hostOk = new Map(); // host -> expiry
async function assertPublic(url) {
    const u = new URL(url);
    if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error('Only http(s) URLs are allowed');
    if (ALLOW_PRIVATE) return;
    const host = u.hostname.replace(/^\[|\]$/g, '');
    if ((hostOk.get(host) || 0) > Date.now()) return;
    const addrs = net.isIP(host) ? [{ address: host }] : await dns.lookup(host, { all: true });
    if (addrs.some((a) => isPrivateIp(a.address))) throw new Error('Host resolves to a private address');
    hostOk.set(host, Date.now() + 60_000);
}

// ---------- HTTP ----------

// Fetch a URL fully into a Buffer. Follows redirects manually (so each hop is
// checked), retries transient failures, and supports byte ranges.
async function get(url, headers = {}, range = null, tries = 4) {
    const h = { ...headers };
    if (range) h.Range = `bytes=${range.start}-${range.start + range.len - 1}`;
    for (let attempt = 1; ; attempt++) {
        try {
            let u = url;
            for (let hop = 0; hop < 5; hop++) {
                await assertPublic(u);
                const r = await fetch(u, { headers: h, redirect: 'manual', signal: AbortSignal.timeout(60_000) });
                const loc = r.headers.get('location');
                if (r.status >= 300 && r.status < 400 && loc) { u = new URL(loc, u).href; continue; }
                if (!r.ok) { const e = new Error(`HTTP ${r.status} for ${u}`); e.status = r.status; throw e; }
                const buf = Buffer.from(await r.arrayBuffer());
                // Server ignored the Range header and sent the whole file.
                return range && r.status === 200 ? buf.subarray(range.start, range.start + range.len) : buf;
            }
            throw new Error('Too many redirects');
        } catch (e) {
            const permanent = (e.status && e.status < 500 && e.status !== 429) || /private address|Only http/.test(e.message);
            if (attempt >= tries || permanent) throw e;
            await sleep(400 * 2 ** attempt);
        }
    }
}

// ---------- Parsing ----------

function parseAttrs(s) {
    const out = {};
    for (const m of s.matchAll(/([A-Z0-9-]+)=("[^"]*"|[^,]*)/g)) out[m[1]] = m[2].replace(/^"|"$/g, '');
    return out;
}
const attrsOf = (line) => parseAttrs(line.slice(line.indexOf(':') + 1));
const abs = (u, base) => new URL(u, base).href;

// Master playlist -> selectable variants, audio and subtitle tracks.
// A media playlist is returned as a single "variant".
function parseMaster(text, base) {
    if (!text.trimStart().startsWith('#EXTM3U')) throw new Error('Not an M3U8 playlist');
    if (!text.includes('#EXT-X-STREAM-INF')) {
        return { master: false, variants: [{ url: base, label: 'Single stream' }], audio: [], subtitles: [] };
    }
    const lines = text.split(/\r?\n/).map((l) => l.trim());
    const variants = [], audio = [], subtitles = [];
    const seen = new Set();
    for (let i = 0; i < lines.length; i++) {
        const l = lines[i];
        if (l.startsWith('#EXT-X-STREAM-INF:')) {
            const a = attrsOf(l);
            let j = i + 1;
            while (j < lines.length && (!lines[j] || lines[j][0] === '#')) j++;
            if (j >= lines.length) continue;
            const url = abs(lines[j], base);
            if (seen.has(url)) continue;
            seen.add(url);
            variants.push({
                url,
                bandwidth: +(a['AVERAGE-BANDWIDTH'] || a.BANDWIDTH) || 0,
                resolution: a.RESOLUTION || '',
                fps: a['FRAME-RATE'] || '',
                codecs: a.CODECS || '',
            });
        } else if (l.startsWith('#EXT-X-MEDIA:')) {
            const a = attrsOf(l);
            if (!a.URI || (a.TYPE !== 'AUDIO' && a.TYPE !== 'SUBTITLES')) continue;
            const t = { url: abs(a.URI, base), name: a.NAME || a.LANGUAGE || 'Track', lang: a.LANGUAGE || '', group: a['GROUP-ID'] || '', default: a.DEFAULT === 'YES' };
            (a.TYPE === 'AUDIO' ? audio : subtitles).push(t);
        }
    }
    variants.sort((x, y) => y.bandwidth - x.bandwidth);
    return { master: true, variants, audio, subtitles };
}

function parseRange(s, prevEnd) {
    const [len, off] = s.split('@');
    return { len: +len, start: off === undefined ? prevEnd : +off };
}

// Media playlist -> ordered segment list.
function parseMedia(text, base) {
    let seq = 0, key = null, map = null, emittedMap = null, pending = null, lastUri = null, nextOff = 0, ended = false;
    const segments = [];
    for (const raw of text.split(/\r?\n/)) {
        const line = raw.trim();
        if (!line) continue;
        if (line[0] === '#') {
            if (line.startsWith('#EXT-X-MEDIA-SEQUENCE:')) seq = +line.split(':')[1] || 0;
            else if (line.startsWith('#EXT-X-ENDLIST')) ended = true;
            else if (line.startsWith('#EXT-X-KEY:')) {
                const a = attrsOf(line);
                if (a.METHOD === 'NONE') key = null;
                else if (a.METHOD === 'AES-128') key = { uri: abs(a.URI, base), iv: a.IV || null };
                else throw new Error(`Unsupported encryption: ${a.METHOD}`);
            } else if (line.startsWith('#EXT-X-MAP:')) {
                const a = attrsOf(line);
                map = { uri: abs(a.URI, base), range: a.BYTERANGE ? parseRange(a.BYTERANGE, 0) : null };
            } else if (line.startsWith('#EXT-X-BYTERANGE:')) pending = line.split(':')[1];
            continue;
        }
        const url = abs(line, base);
        let range = null;
        if (pending) {
            range = parseRange(pending, url === lastUri ? nextOff : 0);
            nextOff = range.start + range.len;
            pending = null;
        }
        lastUri = url;
        segments.push({ url, range, key, seq: seq + segments.length, map: map !== emittedMap ? map : null });
        emittedMap = map;
    }
    if (!ended) throw new Error('Live or unfinished playlists are not supported (no #EXT-X-ENDLIST)');
    if (!segments.length) throw new Error('Playlist has no segments');
    return { segments };
}

// Fetch and parse a track playlist. Subtitle tracks may be a single .vtt file.
async function loadTrack(url, headers) {
    const text = (await get(url, headers)).toString('utf8');
    if (text.trimStart().startsWith('WEBVTT')) return { segments: [{ url, range: null, key: null, seq: 0, map: null }] };
    if (!text.trimStart().startsWith('#EXTM3U')) throw new Error('Not an M3U8 playlist');
    if (text.includes('#EXT-X-STREAM-INF')) throw new Error('Expected a media playlist but got a master playlist');
    return parseMedia(text, url);
}

// ---------- Download ----------

function stripVttHeader(buf) {
    const t = buf.toString('utf8');
    const i = t.search(/\r?\n\r?\n/);
    return Buffer.from(i < 0 ? '' : t.slice(i));
}

// Download segments with `concurrency` requests in flight and append them to
// outPath strictly in playlist order. Memory is bounded by `concurrency` segments.
async function downloadTrack({ segments, outPath, headers, concurrency, isVtt, onSegment }) {
    const memo = new Map();
    const once1 = (k, fn) => { if (!memo.has(k)) memo.set(k, fn()); return memo.get(k); };

    async function fetchSeg(i) {
        const s = segments[i];
        let data = await get(s.url, headers, s.range);
        const wire = data.length;
        if (s.key) {
            const key = await once1(s.key.uri, () => get(s.key.uri, headers));
            const iv = s.key.iv
                ? Buffer.from(s.key.iv.replace(/^0x/i, '').padStart(32, '0'), 'hex')
                : Buffer.concat([Buffer.alloc(12), Buffer.from([(s.seq >>> 24) & 255, (s.seq >>> 16) & 255, (s.seq >>> 8) & 255, s.seq & 255])]);
            const d = crypto.createDecipheriv('aes-128-cbc', key, iv);
            data = Buffer.concat([d.update(data), d.final()]);
        }
        if (s.map) {
            const init = await once1(s.map.uri + (s.map.range ? '@' + s.map.range.start : ''), () => get(s.map.uri, headers, s.map.range));
            data = Buffer.concat([init, data]);
        }
        if (isVtt) data = Buffer.concat([i === 0 ? data : stripVttHeader(data), Buffer.from('\n')]);
        return { data, wire };
    }

    const n = segments.length;
    const inflight = new Map();
    const start = (i) => { const p = fetchSeg(i); p.catch(() => { }); inflight.set(i, p); };
    for (let i = 0; i < Math.min(concurrency, n); i++) start(i);

    const out = fs.createWriteStream(outPath);
    try {
        for (let i = 0; i < n; i++) {
            const { data, wire } = await inflight.get(i);
            inflight.delete(i);
            if (i + concurrency < n) start(i + concurrency);
            if (!out.write(data)) await once(out, 'drain');
            onSegment(wire);
        }
        out.end();
        await once(out, 'finish');
    } catch (e) {
        out.destroy();
        throw e;
    }
}

module.exports = { get, parseMaster, parseMedia, loadTrack, downloadTrack, isPrivateIp };