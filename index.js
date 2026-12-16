'use strict';

// index.js — web server (entry point).
//   /                    dashboard (start bots, see status)
//   /hls/index.m3u8      live audio stream
//   /start-bot           POST: start Zero + DJ
//   /api/status          now-playing text (no auth)
//   /api/healthz         health check (no auth)
//   /api/search?query=   YouTube search (basic auth)
//   /api/stream?id=|query=  direct audio URL (basic auth)
// Everything YouTube / IMVU related lives in bot.js.
//   /api/admin/cookies   GET status (no auth) / POST paste / DELETE  (header x-admin-password)
// Cookies are pasted in the dashboard; set ADMIN_PASSWORD to allow saving them.

const express = require('express');
const http = require('http');
const crypto = require('crypto');
const bot = require('./bot');

const { initializeBots, killBots, audioState, hlsDir } = bot;

const app = express();
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// --- GLOBAL ERROR SHIELD ---
process.on('uncaughtException', (err) => {
    if (err.code === 'EPIPE') return;
    console.error('[SYSTEM ERROR]', err);
});

const WEB_PORT = process.env.PORT || 8080;
const FIXED_ROOM_ID = process.env.ROOM_ID || 'YOUR_DEFAULT_ROOM_ID_HERE';

// --- LIVE HLS PLAYLIST AND SEGMENT STREAMING ---
app.use('/hls', (req, res, next) => {
    res.set({
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Headers': '*',
        'Cache-Control': 'no-cache, no-store, must-revalidate, private',
        'Pragma': 'no-cache',
        'Expires': '0'
    });
    if (req.path.endsWith('.m3u8')) res.set('Content-Type', 'application/vnd.apple.mpegurl');
    else if (req.path.endsWith('.ts')) res.set('Content-Type', 'video/MP2T');
    next();
}, express.static(hlsDir));

// --- BASIC AUTH (for the optional YouTube API routes) ---
const sha = (s) => crypto.createHash('sha256').update(String(s)).digest();

function requireBasicAuth(req, res, next) {
    const user = process.env.STREAM_API_USER;
    const pass = process.env.STREAM_API_PASS;
    if (!user || !pass) return res.status(500).json({ error: 'STREAM_API_USER / STREAM_API_PASS not set on server' });

    const m = /^Basic\s+(.+)$/i.exec(req.headers.authorization || '');
    let name = '';
    let given = '';
    if (m) {
        const decoded = Buffer.from(m[1], 'base64').toString('utf8');
        const i = decoded.indexOf(':');
        if (i >= 0) { name = decoded.slice(0, i); given = decoded.slice(i + 1); }
    }
    const ok = m && crypto.timingSafeEqual(sha(name), sha(user)) && crypto.timingSafeEqual(sha(given), sha(pass));
    if (!ok) return res.status(401).json({ error: 'Unauthorized' });
    next();
}

// --- ADMIN (cookie paste) ---
function requireAdmin(req, res, next) {
    const pass = process.env.ADMIN_PASSWORD;
    if (!pass) return res.status(500).json({ error: 'ADMIN_PASSWORD is not set on the server' });
    const given = String(req.headers['x-admin-password'] || '');
    if (!crypto.timingSafeEqual(sha(given), sha(pass))) return res.status(401).json({ error: 'Wrong admin password' });
    next();
}

app.get('/api/admin/cookies', (_req, res) => res.json(bot.getCookieInfo()));

app.post('/api/admin/cookies', requireAdmin, (req, res) => {
    try {
        const count = bot.setCookies(req.body?.cookies);
        res.json({ ...bot.getCookieInfo(), message: `Saved ${count} cookies` });
    } catch (err) {
        res.status(400).json({ error: err.message });
    }
});

app.delete('/api/admin/cookies', requireAdmin, (_req, res) => {
    bot.clearCookies();
    res.json({ message: 'Cookies deleted' });
});

// --- API ---
app.get('/api/healthz', (_req, res) => res.json({ status: 'ok' }));

app.get('/api/status', (_req, res) => res.json({ status: audioState.nowPlaying }));

app.get('/api/search', requireBasicAuth, async (req, res) => {
    const query = String(req.query.query ?? '').trim();
    if (!query) return res.status(400).json({ error: 'Missing required query parameter: query' });
    try {
        res.json({ results: await bot.ytSearch(query) });
    } catch (err) {
        res.status(500).json({ error: err.message || 'Search failed' });
    }
});

app.get('/api/stream', requireBasicAuth, async (req, res) => {
    const videoId = String(req.query.id ?? '').trim();
    const query = String(req.query.query ?? '').trim();
    if (!videoId && !query) return res.status(400).json({ error: 'Missing required parameter: id or query' });

    try {
        const ID = /^[a-zA-Z0-9_-]{11}$/;
        let resolvedId = ID.test(videoId) ? videoId : '';
        if (!resolvedId && ID.test(query)) resolvedId = query;
        if (!resolvedId) resolvedId = bot.parseVideoId(query) || bot.parseVideoId(videoId) || '';

        let streamUrl;
        if (resolvedId) {
            streamUrl = await bot.extractStreamUrl(resolvedId);
        } else {
            if (!query) return res.status(400).json({ error: 'Invalid video id' });
            const r = await bot.extractFromQuery(query);
            if (!r) return res.status(502).json({ error: 'Could not resolve a video ID for that query' });
            resolvedId = r.id;
            streamUrl = r.url;
        }
        if (!streamUrl) return res.status(502).json({ error: 'Could not extract stream URL' });
        res.json({ stream_url: streamUrl, video_id: resolvedId });
    } catch (err) {
        res.status(500).json({ error: err.message || 'Stream extraction failed' });
    }
});

// --- DASHBOARD ---
app.get('/', (req, res) => {
    res.send(`
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Bot Cluster Console</title>
        <style>
            * { box-sizing: border-box; margin: 0; padding: 0; }
            body { background-color: #0f172a; color: #f8fafc; font-family: system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 24px; }
            .card { background: #1e293b; width: 100%; max-width: 520px; padding: 32px; border-radius: 12px; border: 1px solid #334155; box-shadow: 0 10px 25px -5px rgba(0,0,0,.5); }
            h2 { color: #fff; font-size: 22px; text-align: center; font-weight: 700; margin-bottom: 6px; }
            .subtitle { color: #94a3b8; font-size: 14px; text-align: center; margin-bottom: 24px; }
            .status-card { background: #0f172a; padding: 14px 18px; border-radius: 8px; font-size: 14px; display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; border: 1px solid #334155; }
            .status-label { color: #94a3b8; font-weight: 500; }
            .status-val { color: #38bdf8; font-weight: 600; }
            .input-group { margin-bottom: 18px; }
            label { display: block; color: #cbd5e1; font-size: 13px; font-weight: 600; margin-bottom: 6px; text-transform: uppercase; letter-spacing: .5px; }
            input { width: 100%; padding: 12px 14px; background: #0f172a; border: 1px solid #334155; border-radius: 8px; color: #fff; font-size: 15px; }
            input:focus { border-color: #38bdf8; outline: none; box-shadow: 0 0 0 3px rgba(56,189,248,.15); }
            .divider { height: 1px; background: #334155; margin: 24px 0; }
            button { width: 100%; padding: 14px; margin-top: 8px; border: none; border-radius: 8px; font-size: 16px; font-weight: 700; cursor: pointer; background: #0284c7; color: #fff; }
            button:hover { background: #0369a1; }
            textarea { width: 100%; min-height: 140px; padding: 12px 14px; background: #0f172a; border: 1px solid #334155; border-radius: 8px; color: #fff; font-size: 12px; font-family: ui-monospace, Menlo, Consolas, monospace; resize: vertical; }
            textarea:focus { border-color: #38bdf8; outline: none; }
            button.bad { background: #dc2626; }
            button.bad:hover { background: #b91c1c; }
            #msg, #ckmsg { text-align: center; font-size: 14px; margin-top: 18px; color: #38bdf8; font-weight: 500; min-height: 20px; }
        </style>
    </head>
    <body>
        <div class="card">
            <h2>Bot Network Controller</h2>
            <p class="subtitle">Deploy and manage Zero and DJ in room: ${FIXED_ROOM_ID}</p>

            <div class="status-card">
                <span class="status-label">Stream Status:</span>
                <span class="status-val" id="state-val">Syncing...</span>
            </div>
            <div class="status-card" style="margin-bottom:24px">
                <span class="status-label">YouTube Cookies:</span>
                <span class="status-val" id="ck-val">Syncing...</span>
            </div>

            <div class="input-group">
                <label for="g_user">Greeter Bot (Zero)</label>
                <input type="text" id="g_user" placeholder="Enter Zero username">
            </div>
            <div class="input-group">
                <label for="dj_user">Music DJ Bot</label>
                <input type="text" id="dj_user" placeholder="Enter DJ username">
            </div>

            <div class="divider"></div>

            <div class="input-group">
                <label for="shared_pass">Master Password (All Accounts)</label>
                <input type="password" id="shared_pass" placeholder="Enter password for both bots">
            </div>

            <button onclick="run('/start-bot')">Initialize Both Bots</button>
            <div id="msg"></div>

            <div class="divider"></div>

            <div class="input-group">
                <label for="cookie_input">YouTube Cookies</label>
                <textarea id="cookie_input" placeholder="Paste the JSON array (Cookie-Editor / EditThisCookie) or Netscape cookies.txt here"></textarea>
            </div>
            <div class="input-group">
                <label for="admin_pass">Admin Password</label>
                <input type="password" id="admin_pass" placeholder="ADMIN_PASSWORD from server settings">
            </div>
            <button onclick="saveCookies()">Save Cookies</button>
            <button class="bad" onclick="deleteCookies()">Delete Cookies</button>
            <div id="ckmsg"></div>
        </div>

        <script>
            async function getStatus() {
                try {
                    const r = await fetch('/api/status');
                    const d = await r.json();
                    document.getElementById('state-val').innerText = d.status || "Standby";
                } catch(e){}
            }
            setInterval(getStatus, 3000);
            getStatus();


            async function loadCookies() {
                try {
                    const r = await fetch('/api/admin/cookies');
                    const d = await r.json();
                    let t = d.hasCookies ? ('Loaded (' + d.cookieCount + ')') : 'None';
                    if (d.hasCookies && d.updatedAt) t += ' · ' + new Date(d.updatedAt).toLocaleString();
                    document.getElementById('ck-val').innerText = t;
                } catch(e){}
            }
            loadCookies();

            async function cookieCall(method, body) {
                const ck = document.getElementById('ckmsg');
                ck.innerText = "Working...";
                try {
                    const opts = { method: method, headers: { 'x-admin-password': document.getElementById('admin_pass').value } };
                    if (body) { opts.headers['Content-Type'] = 'application/json'; opts.body = JSON.stringify(body); }
                    const r = await fetch('/api/admin/cookies', opts);
                    const d = await r.json();
                    ck.innerText = d.message || d.error || "Done.";
                    if (r.ok) { document.getElementById('cookie_input').value = ''; loadCookies(); }
                } catch(e) { ck.innerText = "Network connection error."; }
            }
            function saveCookies() {
                const v = document.getElementById('cookie_input').value.trim();
                if (!v) { document.getElementById('ckmsg').innerText = "Paste cookies first."; return; }
                cookieCall('POST', { cookies: v });
            }
            function deleteCookies() {
                if (confirm('Delete the stored YouTube cookies?')) cookieCall('DELETE');
            }

            async function run(url) {
                const msgDiv = document.getElementById('msg');
                msgDiv.innerText = "Deploying bot cluster...";
                const bodyData = {
                    g_user: document.getElementById('g_user').value.trim(),
                    dj_user: document.getElementById('dj_user').value.trim(),
                    pass: document.getElementById('shared_pass').value
                };
                try {
                    const r = await fetch(url, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(bodyData)
                    });
                    const d = await r.json();
                    msgDiv.innerText = d.message || d.status || d.error || "Done.";
                    if (d.status === "Success") setTimeout(() => { location.reload(); }, 1500);
                } catch(e) {
                    msgDiv.innerText = "Network connection error.";
                }
            }
        </script>
    </body>
    </html>
    `);
});

app.post('/start-bot', async (req, res) => {
    const { g_user, dj_user, pass } = req.body;
    if (!g_user || !dj_user || !pass) {
        return res.status(400).json({ error: 'Both bot usernames and the master password are required.' });
    }
    try {
        await killBots();
        await initializeBots(g_user, pass, dj_user, pass, FIXED_ROOM_ID);
        res.json({ status: 'Success', message: 'Bot cluster online.' });
    } catch (error) {
        res.status(500).json({ error: 'Deployment error.', details: error.message });
    }
});

app.use((_req, res) => res.status(404).json({ error: 'Not found' }));

const server = http.createServer(app);

server.listen(WEB_PORT, '0.0.0.0', () => {
    console.log(`🚀 System Online on Port ${WEB_PORT}`);
    console.log(`📡 Your Stream Endpoint: http://localhost:${WEB_PORT}/hls/index.m3u8`);
    console.log(`yt-dlp: ${bot.YTDLP_PATH}`);
});
