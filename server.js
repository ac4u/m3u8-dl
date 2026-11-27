'use strict';
// HLS downloader server: probe playlists, queue jobs, merge with ffmpeg, serve results.
const http = require('node:http');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
const { get, parseMaster, loadTrack, downloadTrack } = require('./hls');

// ffmpeg binary: env override -> npm-bundled static binary -> system PATH.
const FFMPEG = process.env.FFMPEG_PATH || (() => {
    try { return require('@ffmpeg-installer/ffmpeg').path; } catch { return 'ffmpeg'; }
})();

const PORT = +process.env.PORT || 3000;
const MAX_JOBS = +process.env.MAX_JOBS || 2;            // jobs processed at once
const SEG_CONC = +process.env.SEGMENT_CONCURRENCY || 8; // parallel segment requests per track
const TTL_MS = (+process.env.TTL_MINUTES || 60) * 60_000;
const DATA = path.resolve(process.env.DATA_DIR || 'data');
const INDEX_HTML = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));

const jobs = new Map();
const queue = [];
let running = 0;

// ---------- helpers ----------

const json = (res, code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(obj));
};

async function readJson(req) {
    let size = 0;
    const chunks = [];
    for await (const c of req) {
        size += c.length;
        if (size > 64 * 1024) throw Object.assign(new Error('Request too large'), { status: 413 });
        chunks.push(c);
    }
    try { return JSON.parse(Buffer.concat(chunks).toString() || '{}'); }
    catch { throw Object.assign(new Error('Invalid JSON'), { status: 400 }); }
}

function parseHeaders(str) {
    const h = {};
    for (const line of String(str || '').split('\n')) {
        const i = line.indexOf(':');
        const k = line.slice(0, i).trim();
        if (i > 0 && /^[\w-]+$/.test(k)) h[k] = line.slice(i + 1).trim();
    }
    return h;
}

const validUrl = (u) => { try { return /^https?:$/.test(new URL(u).protocol); } catch { return false; } };
const cleanName = (s) => String(s || '').replace(/[\\/:*?"<>|\x00-\x1f]/g, '').trim().slice(0, 100);

// Resolves with stdout on exit 0; otherwise rejects with an Error carrying .stderr and .code.
function run(cmd, args) {
    return new Promise((resolve, reject) => {
        const p = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        let out = '', err = '';
        p.stdout.on('data', (d) => (out += d));
        p.stderr.on('data', (d) => (err = (err + d).slice(-8000)));
        p.on('error', reject);
        p.on('close', (code) => {
            if (code === 0) return resolve(out);
            const e = new Error(`${cmd} failed: ${err.trim().slice(-2000)}`);
            e.stderr = err;
            e.code = code;
            reject(e);
        });
    });
}

// ---------- job state and live updates ----------

function view(j) {
    return {
        id: j.id, status: j.status, name: j.name, queuePos: j.queuePos, error: j.error,
        done: j.done, total: j.total, bytes: j.bytes, tracks: j.tracks,
        size: j.size, downloadUrl: j.status === 'done' ? `/download/${j.id}` : null,
        expiresAt: j.finishedAt ? j.finishedAt + TTL_MS : null,
    };
}

function push(j) {
    const msg = `data: ${JSON.stringify(view(j))}\n\n`;
    for (const res of j.listeners) res.write(msg);
}

// Immediate for state changes, throttled for progress ticks.
function notify(j, now) {
    if (now) { clearTimeout(j.timer); j.timer = null; return push(j); }
    if (j.timer) return;
    j.timer = setTimeout(() => { j.timer = null; push(j); }, 250);
}

function setStatus(j, status, extra = {}) {
    Object.assign(j, { status }, extra);
    notify(j, true);
}

// ---------- queue ----------

function pump() {
    while (running < MAX_JOBS && queue.length) {
        const j = queue.shift();
        running++;
        process_(j).finally(() => { running--; pump(); });
    }
    queue.forEach((j, i) => { if (j.queuePos !== i + 1) { j.queuePos = i + 1; notify(j, true); } });
}

async function process_(j) {
    const dir = path.join(DATA, j.id);
    try {
        j.queuePos = 0;
        setStatus(j, 'preparing');
        await fsp.mkdir(dir, { recursive: true });

        const specs = [
            { kind: 'video', ...j.spec.video, label: 'Video' },
            ...j.spec.audio.map((a) => ({ kind: 'audio', ...a, label: `Audio: ${a.name}` })),
            ...j.spec.subs.map((s) => ({ kind: 'sub', ...s, label: `Subtitles: ${s.name}` })),
        ];
        await Promise.all(specs.map(async (s, i) => {
            s.track = await loadTrack(s.url, j.headers);
            s.file = path.join(dir, `track${i}${s.kind === 'sub' ? '.vtt' : s.track.segments.some((x) => x.map) ? '.mp4' : '.ts'}`);
        }));
        j.tracks = specs.map((s) => ({ label: s.label, done: 0, total: s.track.segments.length }));
        j.total = j.tracks.reduce((n, t) => n + t.total, 0);
        setStatus(j, 'downloading');

        const results = await Promise.allSettled(specs.map((s, i) => downloadTrack({
            segments: s.track.segments, outPath: s.file, headers: j.headers, concurrency: SEG_CONC, isVtt: s.kind === 'sub',
            onSegment: (wire) => { j.tracks[i].done++; j.done++; j.bytes += wire; notify(j); },
        })));
        const failed = results.find((r) => r.status === 'rejected');
        if (failed) throw failed.reason;

        setStatus(j, 'merging');
        const out = path.join(dir, 'out.mp4');
        await merge(specs, out);
        await Promise.all(specs.map((s) => fsp.rm(s.file, { force: true })));
        const { size } = await fsp.stat(out);
        j.file = out;
        j.size = size;
        j.finishedAt = Date.now();
        setStatus(j, 'done');
    } catch (e) {
        j.finishedAt = Date.now();
        setStatus(j, 'error', { error: e.message });
        await fsp.rm(dir, { recursive: true, force: true });
    }
}

// Count audio streams in a file using ffmpeg only (no ffprobe needed).
// `ffmpeg -i file` with no output exits non-zero but prints stream info to stderr.
async function countAudioStreams(file) {
    let info = '';
    try {
        await run(FFMPEG, ['-hide_banner', '-i', file]);
    } catch (e) {
        if (e.code === undefined) throw e; // spawn failure (binary missing), not the expected exit
        info = e.stderr || '';
    }
    return (info.match(/^\s*Stream #\d+:\d+.*: Audio:/gm) || []).length;
}

async function merge(specs, out) {
    const [video, ...rest] = specs;
    // Video playlists may carry muxed audio; extra audio tracks come after it.
    const muxed = await countAudioStreams(video.file);
    const args = ['-y', '-v', 'error', '-i', video.file];
    rest.forEach((s) => args.push('-i', s.file));
    args.push('-map', '0:v', '-map', '0:a?');
    rest.forEach((s, i) => args.push('-map', `${i + 1}:${s.kind === 'audio' ? 'a' : 's'}`));
    let a = muxed, t = 0;
    for (const s of rest) {
        const meta = [`title=${s.name}`, ...(/^[a-z]{3}$/i.test(s.lang) ? [`language=${s.lang}`] : [])];
        const sel = s.kind === 'audio' ? `a:${a++}` : `s:${t++}`;
        meta.forEach((m) => args.push(`-metadata:s:${sel}`, m));
    }
    args.push('-c', 'copy', '-c:s', 'mov_text', '-strict', '-2', '-movflags', '+faststart', out);
    await run(FFMPEG, args);
}

// ---------- routes ----------

function sendFile(req, res, j) {
    const { size } = fs.statSync(j.file);
    let start = 0, end = size - 1, code = 200;
    const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
    if (m && (m[1] || m[2])) {
        if (m[1] === '') start = Math.max(0, size - +m[2]);
        else { start = +m[1]; if (m[2]) end = Math.min(+m[2], end); }
        if (start > end) { res.writeHead(416, { 'Content-Range': `bytes */${size}` }); return res.end(); }
        code = 206;
    }
    const headers = {
        'Content-Type': 'video/mp4', 'Accept-Ranges': 'bytes', 'Content-Length': end - start + 1,
        'Content-Disposition': `attachment; filename*=UTF-8''${encodeURIComponent(j.name)}.mp4`,
    };
    if (code === 206) headers['Content-Range'] = `bytes ${start}-${end}/${size}`;
    res.writeHead(code, headers);
    fs.createReadStream(j.file, { start, end }).pipe(res);
}

async function handle(req, res) {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;

    if (req.method === 'GET' && p === '/') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        return res.end(INDEX_HTML);
    }

    if (req.method === 'POST' && p === '/api/probe') {
        const { url: u, headers } = await readJson(req);
        if (!validUrl(u)) return json(res, 400, { error: 'Enter a valid http(s) URL' });
        const text = (await get(u, parseHeaders(headers))).toString('utf8');
        return json(res, 200, parseMaster(text, u));
    }

    if (req.method === 'POST' && p === '/api/jobs') {
        const b = await readJson(req);
        const pick = (list, max) => (Array.isArray(list) ? list : []).slice(0, max)
            .filter((t) => t && validUrl(t.url))
            .map((t) => ({ url: t.url, name: String(t.name || 'Track').slice(0, 80), lang: String(t.lang || '').slice(0, 16) }));
        const video = pick([b.video], 1)[0];
        if (!video) return json(res, 400, { error: 'Select a video quality' });
        const base = cleanName(b.name) || cleanName(path.basename(new URL(video.url).pathname, path.extname(video.url))) || 'video';
        const j = {
            id: crypto.randomUUID(), status: 'queued', name: base, headers: parseHeaders(b.headers),
            spec: { video, audio: pick(b.audio, 16), subs: pick(b.subs, 32) },
            queuePos: 0, done: 0, total: 0, bytes: 0, tracks: [], listeners: new Set(), timer: null,
        };
        jobs.set(j.id, j);
        queue.push(j);
        pump();
        return json(res, 202, view(j));
    }

    let m = /^\/api\/jobs\/([\w-]+)(\/events)?$/.exec(p);
    if (req.method === 'GET' && m) {
        const j = jobs.get(m[1]);
        if (!j) return json(res, 404, { error: 'Job not found (it may have expired)' });
        if (!m[2]) return json(res, 200, view(j));
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no' });
        res.write(`data: ${JSON.stringify(view(j))}\n\n`);
        j.listeners.add(res);
        const ping = setInterval(() => res.write(': ping\n\n'), 15_000);
        req.on('close', () => { clearInterval(ping); j.listeners.delete(res); });
        return;
    }

    m = /^\/download\/([\w-]+)$/.exec(p);
    if (req.method === 'GET' && m) {
        const j = jobs.get(m[1]);
        if (!j || j.status !== 'done') return json(res, 404, { error: 'File not available' });
        return sendFile(req, res, j);
    }

    json(res, 404, { error: 'Not found' });
}

const server = http.createServer((req, res) => {
    handle(req, res).catch((e) => {
        if (res.headersSent) return res.destroy();
        json(res, e.status || 502, { error: e.message });
    });
});

// Expire finished jobs and their files.
setInterval(() => {
    for (const [id, j] of jobs) {
        if (j.finishedAt && Date.now() - j.finishedAt > TTL_MS) {
            jobs.delete(id);
            fsp.rm(path.join(DATA, id), { recursive: true, force: true });
        }
    }
}, 60_000).unref();

fs.rmSync(DATA, { recursive: true, force: true }); // files from a previous run have no job record
fs.mkdirSync(DATA, { recursive: true });
server.listen(PORT, () => console.log(`Listening on http://localhost:${PORT} (ffmpeg=${FFMPEG}, jobs=${MAX_JOBS}, segment concurrency=${SEG_CONC})`));