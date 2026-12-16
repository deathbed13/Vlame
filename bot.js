'use strict';

// bot.js — everything except the web server:
//   1. YouTube engine (yt-dlp: search + stream URL, cached)
//   2. Cookies pasted in the dashboard (saved to a file, no database)
//   3. IMVU bots (Zero greeter + DJ) and ffmpeg -> HLS audio pipeline

const WebSocket = require('ws');
const axios = require('axios');
const os = require('os');
const { spawn } = require('child_process');
const fs = require('fs');
const path = require('path');

// ============================================================================
// 1. YOUTUBE ENGINE (yt-dlp)
// ============================================================================
const YTDLP_PATH = process.env.YTDLP_PATH || '/usr/local/bin/yt-dlp';
const NODE_PATH = process.env.NODE_PATH_BIN || process.execPath;
const YTDLP_TIMEOUT_MS = 60000;

const STREAM_TTL_MS = (Number(process.env.STREAM_CACHE_TTL_SECONDS) || 1800) * 1000;
const SEARCH_TTL_MS = (Number(process.env.SEARCH_CACHE_TTL_SECONDS) || 300) * 1000;
const CACHE_MAX = 500;
const cache = new Map();    // key -> { value, expires }
const inflight = new Map(); // key -> Promise

function cacheGet(key) {
    const e = cache.get(key);
    if (!e) return undefined;
    if (e.expires <= Date.now()) { cache.delete(key); return undefined; }
    return e.value;
}

function cacheSet(key, value, ttlMs) {
    if (cache.size >= CACHE_MAX) cache.delete(cache.keys().next().value);
    cache.set(key, { value, expires: Date.now() + ttlMs });
}

// Cache successful results; concurrent identical calls share one yt-dlp run.
function cached(key, ttlMsFn, fn) {
    const hit = cacheGet(key);
    if (hit !== undefined) return Promise.resolve(hit);
    if (inflight.has(key)) return inflight.get(key);
    const p = fn()
        .then((value) => {
            if (value != null) cacheSet(key, value, ttlMsFn(value));
            return value;
        })
        .finally(() => inflight.delete(key));
    inflight.set(key, p);
    return p;
}

// Stream URLs carry an expire= epoch; never cache past it (minus 60s margin).
function streamTtl(url) {
    try {
        const u = new URL(url);
        const parts = u.pathname.split('/');
        const i = parts.indexOf('expire');
        const exp = Number((i !== -1 ? parts[i + 1] : null) ?? u.searchParams.get('expire'));
        if (exp) return Math.max(0, Math.min(STREAM_TTL_MS, exp * 1000 - Date.now() - 60000));
    } catch {}
    return STREAM_TTL_MS;
}

const norm = (q) => q.trim().toLowerCase();

// Pull an 11-char video id out of any YouTube URL. Returns null if not one.
function parseVideoId(input) {
    const text = String(input || '').trim();
    if (!/^(https?:\/\/)?([\w-]+\.)?(youtube\.com|youtube-nocookie\.com|youtu\.be)\//i.test(text)) return null;
    try {
        const u = new URL(/^https?:/i.test(text) ? text : `https://${text}`);
        const host = u.hostname.toLowerCase();
        const ID = /^[a-zA-Z0-9_-]{11}$/;
        let id = null;
        if (host === 'youtu.be') id = u.pathname.split('/')[1];
        else {
            id = u.searchParams.get('v');
            if (!id) {
                const m = /^\/(?:shorts|embed|live|v)\/([^/?#]+)/.exec(u.pathname);
                id = m && m[1];
            }
        }
        return id && ID.test(id) ? id : null;
    } catch {
        return null;
    }
}

// ------------------------------------------------------------------ cookies --
// Paste cookies in the dashboard (JSON array from Cookie-Editor / EditThisCookie,
// or Netscape cookies.txt text). They are saved to a file, so no database needed.
// Optional: set YT_COOKIES env var to seed cookies on a fresh deploy.
// Persistence: the file lives in COOKIES_DIR (default /data if it exists, else the
// temp folder). Add a Railway Volume mounted at /data to keep cookies across
// redeploys; without a volume, they reset on each deploy (use YT_COOKIES as backup).
const COOKIES_DIR = process.env.COOKIES_DIR || (fs.existsSync('/data') ? '/data' : os.tmpdir());
const COOKIES_PATH = path.join(COOKIES_DIR, 'yt-cookies.txt');
let cookiesPath = null;
let cookieCount = 0;
let cookiesUpdatedAt = null;

function toNetscape(arr) {
    const lines = ['# Netscape HTTP Cookie File', ''];
    for (const c of arr) {
        const domain = c.domain || '.youtube.com';
        lines.push([
            domain,
            domain.startsWith('.') ? 'TRUE' : 'FALSE',
            c.path || '/',
            c.secure ? 'TRUE' : 'FALSE',
            c.expirationDate ? Math.floor(c.expirationDate) : 0,
            c.name || '',
            c.value || ''
        ].join('\t'));
    }
    return lines.join('\n');
}

function countNetscape(text) {
    return text.split('\n').filter((l) => l.trim() && !l.startsWith('#')).length;
}

// Accepts JSON array or Netscape text. Throws on bad input.
function setCookies(input) {
    let raw = String(input || '').trim();
    if (!raw) throw new Error('No cookie data provided');
    // Some hosts store newlines as the two characters "\n"
    if (!raw.includes('\n') && raw.includes('\\n')) raw = raw.replace(/\\n/g, '\n').replace(/\\t/g, '\t');

    let content;
    let count;
    if (raw.startsWith('[')) {
        const arr = JSON.parse(raw);
        if (!Array.isArray(arr) || arr.length === 0) throw new Error('Cookie JSON array is empty');
        content = toNetscape(arr);
        count = arr.length;
    } else {
        content = raw;
        count = countNetscape(raw);
        if (count === 0) throw new Error('No cookies found in the pasted text');
    }
    fs.mkdirSync(COOKIES_DIR, { recursive: true });
    fs.writeFileSync(COOKIES_PATH, content, { encoding: 'utf8', mode: 0o600 });
    cookiesPath = COOKIES_PATH;
    cookieCount = count;
    cookiesUpdatedAt = new Date().toISOString();
    cache.clear(); // old stream URLs were made with the old cookies
    console.log(`[cookies] Saved ${count} cookies`);
    return count;
}

function clearCookies() {
    try { fs.unlinkSync(COOKIES_PATH); } catch (e) {}
    cookiesPath = null;
    cookieCount = 0;
    cookiesUpdatedAt = null;
    cache.clear();
    console.log('[cookies] Deleted');
}

function initCookies() {
    try {
        if (fs.existsSync(COOKIES_PATH)) {
            cookiesPath = COOKIES_PATH;
            cookieCount = countNetscape(fs.readFileSync(COOKIES_PATH, 'utf8'));
            cookiesUpdatedAt = fs.statSync(COOKIES_PATH).mtime.toISOString();
            console.log(`[cookies] Loaded ${cookieCount} saved cookies from ${COOKIES_PATH}`);
            return;
        }
        if ((process.env.YT_COOKIES || '').trim()) {
            setCookies(process.env.YT_COOKIES);
            return;
        }
    } catch (e) {
        console.error('[cookies] Startup load failed:', e.message);
    }
    console.warn('[cookies] No cookies yet — paste them in the dashboard');
}
initCookies();

// ------------------------------------------------------------------ yt-dlp --
function getBaseArgs() {
    const args = [
        '--no-js-runtimes',
        '--js-runtimes', `node:${NODE_PATH}`,
        '--extractor-args', 'youtube:player_client=web_embedded'
    ];
    if (cookiesPath && fs.existsSync(cookiesPath)) args.push('--cookies', cookiesPath);
    return args;
}

function runYtDlp(args) {
    return new Promise((resolve, reject) => {
        const child = spawn(YTDLP_PATH, args, { env: process.env });
        let stdout = '';
        let stderr = '';
        const timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch (e) {} }, YTDLP_TIMEOUT_MS);
        child.stdout.on('data', (d) => (stdout += d.toString()));
        child.stderr.on('data', (d) => (stderr += d.toString()));
        child.on('error', (e) => { clearTimeout(timer); reject(e); });
        child.on('close', (code) => {
            clearTimeout(timer);
            if (code !== 0) return reject(new Error(stderr.trim() || `yt-dlp exited with code ${code}`));
            resolve(stdout.trim());
        });
    });
}

function formatDuration(seconds) {
    if (!seconds || Number.isNaN(seconds)) return '0:00';
    const m = Math.floor(seconds / 60);
    const s = Math.floor(seconds % 60);
    return `${m}:${String(s).padStart(2, '0')}`;
}

// Up to 5 results: { id, title, artist, duration }
function ytSearch(query) {
    return cached(`s:${norm(query)}`, () => SEARCH_TTL_MS, () => ytSearchUncached(query));
}

async function ytSearchUncached(query) {
    const raw = await runYtDlp([
        ...getBaseArgs(),
        '--dump-json', '--flat-playlist', '--no-warnings',
        `ytsearch5:${query}`
    ]);
    return raw.split('\n').filter(Boolean).map((line) => {
        try {
            const item = JSON.parse(line);
            return {
                id: item.id,
                title: item.title || 'Unknown',
                artist: item.uploader || item.channel || 'Unknown',
                duration: formatDuration(item.duration)
            };
        } catch { return null; }
    }).filter(Boolean);
}

// Search text -> first video id (or null)
function resolveFirstId(query) {
    return cached(`q:${norm(query)}`, () => SEARCH_TTL_MS, async () => {
        try {
            const raw = await runYtDlp([
                ...getBaseArgs(),
                '--dump-json', '--flat-playlist', '--playlist-items', '1', '--no-warnings',
                `ytsearch1:${query}`
            ]);
            const firstLine = raw.split('\n').find(Boolean);
            if (firstLine) return JSON.parse(firstLine).id || null;
        } catch (err) {
            console.error('[yt] search-to-stream resolve error:', err.message);
        }
        return null;
    });
}

// Video id -> direct audio URL. fresh=true skips the cache (used for retries).
function extractStreamUrl(videoId, fresh = false) {
    if (fresh) cache.delete(`v:${videoId}`);
    return cached(`v:${videoId}`, streamTtl, async () => {
        const raw = await runYtDlp([
            ...getBaseArgs(),
            '-g', '-f', 'bestaudio/best', '--no-warnings',
            `https://www.youtube.com/watch?v=${videoId}`
        ]);
        const url = raw.split('\n')[0]?.trim();
        return url && url.startsWith('http') ? url : null;
    });
}

// Search text -> { id, url }
async function extractFromQuery(query) {
    const id = await resolveFirstId(query);
    if (!id) return null;
    const url = await extractStreamUrl(id);
    return url ? { id, url } : null;
}

// ============================================================================
// 2. SHARED STATE
// ============================================================================
const hlsDir = path.join('/tmp', 'hls');
if (!fs.existsSync(hlsDir)) fs.mkdirSync(hlsDir, { recursive: true });

const occupiedNodes = new Map();
const userCache = {};
const MAX_CACHE_SIZE = 200;
const MAX_GREETED_SIZE = 200;
let activeBots = [];

// Shared participant fetch cache (prevents redundant API calls)
let lastParticipantsFetch = 0;
let cachedParticipantsData = null;
let pendingParticipantsPromise = null;

async function getSharedRoomParticipants(roomPath, headers) {
    const now = Date.now();
    if (cachedParticipantsData && (now - lastParticipantsFetch < 10000)) return cachedParticipantsData;
    if (pendingParticipantsPromise) return pendingParticipantsPromise;
    pendingParticipantsPromise = (async () => {
        try {
            const res = await axios.get(`https://api.imvu.com/chat/${roomPath}/participants`, { headers });
            cachedParticipantsData = res.data?.denormalized || {};
            lastParticipantsFetch = Date.now();
            return cachedParticipantsData;
        } catch (e) {
            return cachedParticipantsData || {};
        } finally {
            pendingParticipantsPromise = null;
        }
    })();
    return pendingParticipantsPromise;
}

// Dual queue system
let userSongQueue = [];
let autoSongQueue = [];
let currentSong = null;
let isTransitioning = false;
let currentFFmpegProcess = null;
let activeStreamId = null;
let advancedSearchMemory = {};
const MAX_SEARCH_MEMORIES = 50;
let djContext = null;
let isIdle = false;        // power-saver mode (no ffmpeg running)
let emptySince = null;     // when the room last became empty
let autoFilling = false;   // only one auto-fill lookup at a time
let playToken = 0;         // detects a newer playNext() starting

const playbackState = { nowPlaying: '💿 Standby', queueLength: 0 };
const activeClients = new Set();
const audioState = { nowPlaying: '💿 Standby' };

// ============================================================================
// 3. HELPERS
// ============================================================================
const getAutoFillList = () => {
    const envSongs = process.env.AUTO_FILL_SONGS;
    return envSongs
        ? envSongs.split(',').map((s) => s.trim()).filter((s) => s.length > 0)
        : ['lofi hip hop', 'synthwave background', 'acoustic chill'];
};

const b64 = (str) => Buffer.from(str).toString('base64');

function cleanHlsFolder() {
    try {
        for (const file of fs.readdirSync(hlsDir)) fs.unlinkSync(path.join(hlsDir, file));
    } catch (e) {}
}

function safeKillProcess(proc) {
    if (!proc) return;
    try {
        if (proc.stdout) { proc.stdout.removeAllListeners(); proc.stdout.unpipe(); proc.stdout.destroy(); }
        if (proc.stderr) { proc.stderr.removeAllListeners(); proc.stderr.destroy(); }
        if (proc.stdin) { proc.stdin.removeAllListeners(); proc.stdin.end(); proc.stdin.destroy(); }
        proc.removeAllListeners();
        proc.kill('SIGKILL');
    } catch (e) {}
    if (global.gc) { try { global.gc(); } catch (e) {} }
}

// ============================================================================
// 4. SEARCH / QUEUE (calls the engine directly — no HTTP hop)
// ============================================================================
async function searchYouTube(query) {
    try {
        const tracks = await ytSearch(query);
        return tracks.filter((t) => t && t.id).map((t) => ({
            id: t.id,
            title: (t.title || 'YouTube Video').substring(0, 60),
            artist: t.artist || 'YouTube Creator',
            album: 'YouTube Video',
            duration: t.duration || '0:00'
        }));
    } catch (err) {
        console.error('[search] failed:', err.message);
        return [];
    }
}

async function fetchStreamUrl(videoId, fresh = false) {
    try {
        return await extractStreamUrl(videoId, fresh);
    } catch (err) {
        console.error('[stream] extract failed:', err.message);
        return null;
    }
}

async function maintainAutoQueue() {
    if (isIdle || autoFilling || autoSongQueue.length >= 5) return;
    autoFilling = true;
    try {
        const list = getAutoFillList();
        const randomQuery = list[Math.floor(Math.random() * list.length)];
        const songs = await searchYouTube(randomQuery); // cached 5 min
        if (songs.length > 0) {
            const song = songs[Math.floor(Math.random() * Math.min(songs.length, 5))];
            if (song && !autoSongQueue.some((s) => s.id === song.id) && !userSongQueue.some((s) => s.id === song.id)) {
                const directUrl = await fetchStreamUrl(song.id); // cached until URL expiry
                if (directUrl) {
                    song.resolvedUrl = directUrl;
                    autoSongQueue.push(song);
                }
            }
        }
    } catch (e) {
    } finally {
        autoFilling = false;
    }
}

function displaySearchPage(senderId) {
    if (!djContext) return;
    const session = advancedSearchMemory[senderId];
    if (!session || session.results.length === 0) return;
    const itemsPerPage = 5;
    const startIdx = session.currentPage * itemsPerPage;
    const endIdx = startIdx + itemsPerPage;
    const pageItems = session.results.slice(startIdx, endIdx);
    if (pageItems.length === 0) {
        djContext.sendChat(`⚠️ No more search results available for "${session.query}".`);
        return;
    }
    let listMsg = `🔍 YouTube Results for "${session.query}" [Page ${session.currentPage + 1}]:\n`;
    pageItems.forEach((s, idx) => {
        listMsg += `[${idx + 1}] ${s.title}\n🎤 Channel: ${s.artist}\n⏱️ Duration: ${s.duration}\n\n`;
    });
    if (endIdx < session.results.length) listMsg += `👉 Type $play1-5 or $add1-5\n⏩ Type $snext for more!`;
    else listMsg += `👉 Type $play1-5 or $add1-5 (End of results)`;
    djContext.sendChat(listMsg);
}

// ============================================================================
// 5. AUDIO CONTROL ENGINE (ffmpeg -> HLS)
// ============================================================================
// ---- Idle power saver ------------------------------------------------------
// If nobody (except the bots) is in the room for IDLE_AFTER_SECONDS, stop ffmpeg
// right away (even mid-song) and stop auto-fill lookups. The DJ maintenance loop
// (every 25s) wakes playback as soon as someone is back.
const IDLE_AFTER_MS = (Number(process.env.IDLE_AFTER_SECONDS) || 60) * 1000;

function countHumans() {
    const myCids = activeBots.map((b) => b.myCid).filter(Boolean);
    return Array.from(occupiedNodes.keys()).filter((cid) => !myCids.includes(cid)).length;
}

function enterIdle() {
    if (!isIdle) console.log('[idle] room empty — power saver on');
    isIdle = true;
    activeStreamId = null; // stops the ffmpeg 'close' handler from starting the next song
    if (currentFFmpegProcess) {
        safeKillProcess(currentFFmpegProcess);
        currentFFmpegProcess = null;
    }
    currentSong = null;
    isTransitioning = false;
    audioState.nowPlaying = '💤 Idle Power Saver Mode';
    playbackState.nowPlaying = '💤 Idle Power Saver Mode';
    playbackState.queueLength = userSongQueue.length;
}

function checkIdle() {
    if (countHumans() > 0) {
        emptySince = null;
        if (isIdle) {
            console.log('[idle] someone is back — waking up');
            playNext(false);
        }
        return;
    }
    if (isIdle || userSongQueue.length > 0) return;
    if (!emptySince) { emptySince = Date.now(); return; }
    if (Date.now() - emptySince >= IDLE_AFTER_MS) enterIdle();
}

async function playNext(isManualInterrupt = false) {
    if (isTransitioning && !isManualInterrupt) return;

    if (countHumans() === 0 && userSongQueue.length === 0) {
        enterIdle();
        return;
    }

    isIdle = false;
    emptySince = null;
    const myToken = ++playToken;

    isTransitioning = true;
    activeStreamId = null;

    if (currentFFmpegProcess) {
        safeKillProcess(currentFFmpegProcess);
        currentFFmpegProcess = null;
    }

    let song = null;
    let isFromUserQueue = false;

    if (userSongQueue.length > 0) {
        song = userSongQueue.shift();
        isFromUserQueue = true;
    } else {
        if (autoSongQueue.length === 0) await maintainAutoQueue();
        song = autoSongQueue.shift();
    }

    if (!song) {
        currentSong = null;
        isTransitioning = false;
        audioState.nowPlaying = '💿 Standby';
        playbackState.nowPlaying = '💿 Standby';
        playbackState.queueLength = userSongQueue.length;
        return;
    }

    // Re-resolve (instant cache hit if still valid) so a queued song never plays an expired URL
    const refreshedUrl = await fetchStreamUrl(song.id);
    if (myToken !== playToken) {
        // a newer playNext() took over while we waited: put the song back
        (isFromUserQueue ? userSongQueue : autoSongQueue).unshift(song);
        return;
    }
    if (refreshedUrl) song.resolvedUrl = refreshedUrl;

    const currentSongInstanceId = `${song.id}-${Date.now()}`;
    song.instanceId = currentSongInstanceId;
    activeStreamId = currentSongInstanceId;
    currentSong = song;

    const playlistPath = path.join(hlsDir, 'index.m3u8');
    const segmentPath = path.join(hlsDir, 'seg_%03d.ts');

    const MIN_REAL_PLAYBACK_MS = 5000;
    const MAX_STREAM_RETRIES = 2;

    const startSongProcess = (targetSongObject, retryCount = 0) => {
        if (!currentSong || currentSong.instanceId !== targetSongObject.instanceId || activeStreamId !== targetSongObject.instanceId) {
            isTransitioning = false;
            return;
        }

        isTransitioning = true;
        const resolvedStreamUrl = targetSongObject.resolvedUrl;

        if (!resolvedStreamUrl) {
            isTransitioning = false;
            currentSong = null;
            setTimeout(() => playNext(false), 50);
            return;
        }

        audioState.nowPlaying = `🔊 ${targetSongObject.title}`;
        playbackState.nowPlaying = `🔊 ${targetSongObject.title}`;
        playbackState.queueLength = userSongQueue.length;

        if (djContext && retryCount === 0) {
            const attribution = (isFromUserQueue && targetSongObject.requesterName)
                ? `\n🩶 Requested by: ${targetSongObject.requesterName} 🩶`
                : `\n🐻‍❄️ YouTube Auto Mode`;
            djContext.sendChat(`🎶 Now Streaming: ${targetSongObject.title}\n🎤 Channel: ${targetSongObject.artist}\n⏱️ Length: ${targetSongObject.duration}${attribution}`);
        }

        try {
            if (fs.existsSync(playlistPath)) fs.appendFileSync(playlistPath, '\n#EXT-X-DISCONTINUITY\n');
        } catch (e) {}

        currentFFmpegProcess = spawn('ffmpeg', [
            '-fflags', 'nobuffer+discardcorrupt',
            '-probesize', '32k',
            '-analyzeduration', '0',
            '-re',
            '-reconnect', '1',
            '-reconnect_streamed', '1',
            '-reconnect_delay_max', '5',
            '-user_agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            '-i', resolvedStreamUrl,
            '-vn',
            '-acodec', 'aac',
            '-b:a', '320k',
            '-ar', '48000',
            '-ac', '2',
            '-f', 'hls',
            '-hls_time', '4',
            '-hls_list_size', '10',
            '-hls_flags', 'delete_segments+append_list+omit_endlist',
            '-hls_segment_filename', segmentPath,
            playlistPath
        ], { stdio: ['ignore', 'ignore', 'ignore'] });

        const localProcessRef = currentFFmpegProcess;
        const spawnStartedAt = Date.now();

        localProcessRef.once('close', (code) => {
            if (activeStreamId === targetSongObject.instanceId) {
                safeKillProcess(localProcessRef);
                if (currentFFmpegProcess === localProcessRef) currentFFmpegProcess = null;

                const elapsedMs = Date.now() - spawnStartedAt;
                const wasInstantFailure = code !== 0 && elapsedMs < MIN_REAL_PLAYBACK_MS;

                if (wasInstantFailure && retryCount < MAX_STREAM_RETRIES) {
                    // Stream URL probably expired/blocked: bypass cache and get a fresh one
                    fetchStreamUrl(targetSongObject.id, true).then((freshUrl) => {
                        if (activeStreamId !== targetSongObject.instanceId) {
                            isTransitioning = false;
                            return;
                        }
                        if (freshUrl) {
                            targetSongObject.resolvedUrl = freshUrl;
                            startSongProcess(targetSongObject, retryCount + 1);
                        } else {
                            currentSong = null;
                            isTransitioning = false;
                            playNext(false);
                        }
                    });
                    return;
                }

                currentSong = null;
                isTransitioning = false;
                playNext(false);
            }
        });

        isTransitioning = false;
        maintainAutoQueue();
    };

    if (isFromUserQueue && song.requesterName) {
        audioState.nowPlaying = `🎤 Announcing...`;
        playbackState.nowPlaying = `🎤 Announcing...`;
        playbackState.queueLength = userSongQueue.length;

        const cleanTitle = song.title.replace(/[^a-zA-Z0-9 ]/g, '').substring(0, 35);
        const cleanName = song.requesterName.replace(/[^a-zA-Z0-9 ]/g, '').substring(0, 20);
        const ttsText = `Now playing ${cleanTitle} requested by ${cleanName}`;
        const ttsUrl = `https://translate.google.com/translate_tts?ie=UTF-8&q=${encodeURIComponent(ttsText)}&tl=en&client=tw-ob`;

        try {
            if (fs.existsSync(playlistPath)) fs.appendFileSync(playlistPath, '\n#EXT-X-DISCONTINUITY\n');
        } catch (e) {}

        currentFFmpegProcess = spawn('ffmpeg', [
            '-fflags', 'nobuffer+discardcorrupt',
            '-probesize', '32k',
            '-analyzeduration', '0',
            '-re',
            '-user_agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            '-i', ttsUrl,
            '-af', 'adelay=2000|2000,apad=pad_dur=1.5',
            '-vn',
            '-acodec', 'aac',
            '-b:a', '320k',
            '-ar', '48000',
            '-ac', '2',
            '-f', 'hls',
            '-hls_time', '3',
            '-hls_list_size', '10',
            '-hls_flags', 'delete_segments+append_list+omit_endlist',
            '-hls_segment_filename', segmentPath,
            playlistPath
        ], { stdio: ['ignore', 'ignore', 'ignore'] });

        const ttsProcess = currentFFmpegProcess;
        let hasFiredNext = false;

        const exitHandler = () => {
            if (hasFiredNext) return;
            hasFiredNext = true;
            safeKillProcess(ttsProcess);
            if (currentFFmpegProcess === ttsProcess) currentFFmpegProcess = null;
            if (activeStreamId === currentSongInstanceId) startSongProcess(song);
            else isTransitioning = false;
        };

        ttsProcess.once('close', exitHandler);
        ttsProcess.once('error', exitHandler);
    } else {
        startSongProcess(song);
    }
}

// ============================================================================
// 6. CORE BOT NETWORK SESSIONS (IMVU)
// ============================================================================
async function createBot(username, password, roomId, role) {
    let wsConnection = null;
    let maintenanceLoop = null;
    let currentHeaders = null;
    let currentRoomPath = null;
    let messageQueue = null;
    let roomSubscriptionName = null;
    let myCid = null;
    let chatInstance = null;
    let currentPosition = { node: 0, furni: '0' };

    const localGreetedUsers = new Map();
    const botRef = { myCid: null };

    async function refreshHeaders() {
        try {
            const loginRes = await axios.post('https://api.imvu.com/login', { username, password });
            const denorm = loginRes.data.denormalized;
            const loginKey = Object.keys(denorm).find((k) => k.includes('/login/'));
            const osid = loginKey.split('/').pop();
            const sauce = denorm[loginKey].data.sauce;
            myCid = String(denorm[loginKey].data.user.id.split('/').pop()).replace(/\D/g, '');
            botRef.myCid = myCid;
            const cookieString = (loginRes.headers['set-cookie'] || []).map((c) => c.split(';')[0]).join('; ');

            currentRoomPath = roomId.startsWith('chat-') ? roomId : `chat-${roomId}`;
            currentHeaders = {
                'Cookie': `osid=${osid}; ${cookieString}`,
                'X-IMVU-Sauce': sauce,
                'Accept': 'application/json; charset=utf-8',
                'X-Requested-With': 'XMLHttpRequest',
                'X-IMVU-Application': 'next_desktop/1',
                'Origin': 'https://www.imvu.com',
                'Referer': `https://www.imvu.com/next/chat/${currentRoomPath}/`
            };
            return { osid, cookieString };
        } catch (e) {
            return null;
        }
    }

    async function stayAlive() {
        if (!currentRoomPath || !myCid || !currentHeaders) return;
        try {
            const pingUrl = `https://api.imvu.com/chat/${currentRoomPath}/participants/user-${myCid}`;
            await axios.post(pingUrl, {
                seat_furni_id: String(currentPosition.furni),
                seat_number: parseInt(currentPosition.node)
            }, { headers: { ...currentHeaders, 'X-HTTP-Method-Override': 'PUT' } });
        } catch (e) {
            if (e.response?.status === 401 || e.response?.status === 403) await refreshHeaders();
        }
    }

    function sendChat(message) {
        if (!wsConnection || wsConnection.readyState !== WebSocket.OPEN) return;
        try {
            const payload = b64(JSON.stringify({ chatId: String(chatInstance), message, to: 0, userId: String(myCid) }));
            wsConnection.send(JSON.stringify({ record: 'msg_c2g_send_message', queue: messageQueue, mount: 'messages', message: payload }));
        } catch (e) {}
    }

    async function fetchDisplayName(cid) {
        if (userCache[cid]) return userCache[cid];
        try {
            const res = await axios.get(`https://api.imvu.com/user/user-${cid}`, { headers: currentHeaders });
            const denorm = res.data?.denormalized || {};
            const key = Object.keys(denorm).find((k) => k.includes(`/user/user-${cid}`));
            const displayName = denorm[key]?.data?.display_name;
            if (displayName) {
                if (Object.keys(userCache).length > MAX_CACHE_SIZE) delete userCache[Object.keys(userCache)[0]];
                userCache[cid] = displayName;
                return displayName;
            }
        } catch (e) {}
        return `User-${cid}`;
    }

    async function forceMoveBot(targetNode, furniId = '0') {
        if (!currentRoomPath || !myCid || !currentHeaders) return;
        try {
            currentPosition = { node: parseInt(targetNode), furni: String(furniId) };
            const moveUrl = `https://api.imvu.com/chat/${currentRoomPath}/participants/user-${myCid}`;
            await axios.post(moveUrl, { seat_furni_id: String(furniId), seat_number: parseInt(targetNode) }, {
                headers: { ...currentHeaders, 'X-HTTP-Method-Override': 'PUT' }
            });
        } catch (e) {}
    }

    async function syncRoomParticipants(isInitialSync = false) {
        if (!currentRoomPath || !currentHeaders) return;
        try {
            const denorm = await getSharedRoomParticipants(currentRoomPath, currentHeaders);
            const activeCids = new Set();
            for (const key of Object.keys(denorm)) {
                if (key.includes('/participants/user-')) {
                    const cid = key.split('user-').pop();
                    activeCids.add(cid);
                    const pData = denorm[key]?.data;
                    if (pData?.seat_number !== undefined) occupiedNodes.set(cid, { node: parseInt(pData.seat_number), furni: String(pData.seat_furni_id || '0') });

                    if (cid === myCid && pData?.seat_number !== undefined) {
                        currentPosition = { node: parseInt(pData.seat_number), furni: String(pData.seat_furni_id || '0') };
                    }

                    // Welcome new users (Greeter / Zero)
                    if (role === 'greeter' && cid !== myCid && !localGreetedUsers.has(cid)) {
                        if (localGreetedUsers.size > MAX_GREETED_SIZE) {
                            localGreetedUsers.delete(localGreetedUsers.keys().next().value);
                        }
                        localGreetedUsers.set(cid, Date.now());
                        if (!isInitialSync) {
                            fetchDisplayName(cid).then((name) => {
                                if (name && !name.toLowerCase().includes('guest')) {
                                    sendChat(`🩶💝🩶💝🩶💝🩶💝🩶💝\n💝🩶💝WELCOME🩶💝🩶\n🩶💝🩶 ${name.toUpperCase()}! 💝🩶💝\n💝🩶💝🩶💝🩶💝🩶💝🩶`);
                                }
                            });
                        }
                    }
                }
            }
            for (const id of localGreetedUsers.keys()) {
                if (!activeCids.has(id)) { localGreetedUsers.delete(id); occupiedNodes.delete(id); }
            }
        } catch (e) {}
    }

    async function connect() {
        const session = await refreshHeaders();
        if (!session) { setTimeout(connect, 10000); return; }

        await axios.post(`https://api.imvu.com/chat/${currentRoomPath}/participants`, {}, { headers: currentHeaders }).catch(() => {});
        const roomMeta = await axios.get(`https://api.imvu.com/chat/${currentRoomPath}`, { headers: currentHeaders });
        const roomDataBlock = Object.values(roomMeta.data.denormalized).find((d) => d.data?.imq_queue);
        messageQueue = `/chat/${roomDataBlock.data.imq_queue.split('/').pop()}`;
        roomSubscriptionName = roomDataBlock.name || `inv:/chat/${currentRoomPath}`;
        chatInstance = currentRoomPath.split('-').pop();

        if (wsConnection) {
            wsConnection.removeAllListeners();
            try { wsConnection.terminate(); } catch (e) {}
        }

        wsConnection = new WebSocket('wss://wss-imq.imvu.com/streaming/imvu_pre', {
            headers: { 'Cookie': `osid=${session.osid}; ${session.cookieString}` }
        });

        const subscribe = () => {
            if (!wsConnection || wsConnection.readyState !== WebSocket.OPEN) return;
            wsConnection.send(JSON.stringify({ record: 'msg_c2g_open_floodgates' }));
            wsConnection.send(JSON.stringify({
                record: 'msg_c2g_subscribe',
                queues_with_results: [
                    { record: 'subscription', name: roomSubscriptionName, op_id: 19 },
                    { record: 'subscription', name: messageQueue, op_id: 36 }
                ]
            }));
        };

        wsConnection.on('open', () => {
            wsConnection.send(JSON.stringify({ record: 'msg_c2g_connect', user_id: myCid, cookie: b64(session.osid), op_id: 0 }));
            clearInterval(maintenanceLoop);
            maintenanceLoop = setInterval(async () => {
                if (wsConnection.readyState === WebSocket.OPEN) {
                    subscribe();
                    wsConnection.send(JSON.stringify({ record: 'msg_c2g_pong' }));
                }
                await stayAlive();
                await syncRoomParticipants(false);
                if (role === 'dj') checkIdle();
            }, 25000);
        });

        wsConnection.on('message', async (data) => {
            const msg = JSON.parse(data.toString());
            if (msg.record === 'msg_g2c_ping') wsConnection.send(JSON.stringify({ record: 'msg_c2g_pong' }));

            if (msg.record === 'msg_g2c_result' && msg.op_id === 0) {
                subscribe();
                await syncRoomParticipants(true);
                if (role === 'dj') {
                    djContext = { sendChat, fetchDisplayName };
                    if (!currentSong) setTimeout(() => playNext(false), 2000);
                }
            }

            if (msg.record === 'msg_g2c_send_message' && msg.message) {
                const decoded = JSON.parse(Buffer.from(msg.message, 'base64').toString());
                const rawText = decoded.message || '';
                const text = rawText.toLowerCase().trim();
                const sender = String(decoded.userId).replace(/\D/g, '');
                if (sender === myCid) return;

                // ================= GREETER (ZERO) COMMANDS =================
                if (role === 'greeter' && text.startsWith('$zero ')) {
                    const prompt = rawText.substring(6).trim();
                    if (prompt) {
                        try {
                            const askerName = userCache[sender] || await fetchDisplayName(sender) || 'Someone';

                            const namePromises = Array.from(occupiedNodes.keys()).map(async (cid) => {
                                if (cid === myCid) return null;
                                return userCache[cid] || await fetchDisplayName(cid);
                            });
                            const nameList = (await Promise.all(namePromises)).filter((n) => n !== null && n !== undefined);

                            let roomContext = `There are currently ${occupiedNodes.size} users in this room.`;
                            if (nameList.length > 0) roomContext += ` Present users: ${nameList.join(', ')}.`;

                            const systemPrompt = `You are Zero, a casual room participant. ${roomContext} Respond directly to ${askerName}'s message in 1-2 short, natural sentences. Do NOT repeat or echo their question.`;
                            const userMessage = `${askerName}: ${prompt}`;

                            const response = await axios.post(
                                `https://generativelanguage.googleapis.com/v1beta/models/gemini-3.1-flash-lite:generateContent?key=${process.env.GEMINI_API_KEY}`,
                                { contents: [{ parts: [{ text: `${systemPrompt}\n\nMessage: "${userMessage}"\nResponse:` }] }] }
                            );

                            const aiReply = response.data?.candidates?.[0]?.content?.parts?.[0]?.text?.trim() || 'idk lol';
                            sendChat(`💘 Darling, ${aiReply}`);
                        } catch (e) { sendChat(`💘 Darling, bruh what`); }
                    }
                }

                if (role === 'greeter' && text === '$here') {
                    const pos = occupiedNodes.get(sender);
                    if (pos) {
                        sendChat('💘 Ohkay Darling !...');
                        await forceMoveBot(pos.node, pos.furni);
                    }
                }

                // ================= DJ COMMANDS =================
                if (role === 'dj') {
                    if (text.startsWith('$search ')) {
                        const query = rawText.substring(8).trim();
                        searchYouTube(query).then((songs) => {
                            if (songs.length > 0) {
                                if (Object.keys(advancedSearchMemory).length > MAX_SEARCH_MEMORIES) {
                                    delete advancedSearchMemory[Object.keys(advancedSearchMemory)[0]];
                                }
                                advancedSearchMemory[sender] = { query, results: songs, currentPage: 0 };
                                displaySearchPage(sender);
                            } else {
                                sendChat(`❌ No YouTube results for "${query}"`);
                            }
                        }).catch(() => sendChat(`❌ Search failed.`));
                    }
                    else if (text === '$snext') {
                        const session = advancedSearchMemory[sender];
                        if (session) { session.currentPage++; displaySearchPage(sender); }
                    }
                    else if (/^\$play[1-5]$/.test(text) || /^\$add[1-5]$/.test(text)) {
                        const session = advancedSearchMemory[sender];
                        if (!session) return;
                        const isPlay = text.includes('play');
                        const idx = (session.currentPage * 5) + parseInt(text.replace(isPlay ? '$play' : '$add', '')) - 1;
                        const song = session.results[idx];
                        if (song) {
                            const senderName = await fetchDisplayName(sender);
                            const songEntry = { ...song, requesterCid: sender, requesterName: senderName };

                            fetchStreamUrl(song.id).then((directUrl) => {
                                if (!directUrl) return sendChat(`❌ Could not get audio for that track.`);
                                songEntry.resolvedUrl = directUrl;
                                if (isPlay) {
                                    isTransitioning = false;
                                    userSongQueue.unshift(songEntry);
                                    playbackState.queueLength = userSongQueue.length;
                                    playNext(true);
                                } else {
                                    userSongQueue.push(songEntry);
                                    playbackState.queueLength = userSongQueue.length;
                                    sendChat(`✅ Added: ${song.title} (By ${senderName})`);
                                    if (!currentSong) playNext(false);
                                }
                            });
                        }
                    }
                    else if (text.startsWith('$play ')) {
                        const query = rawText.substring(6).trim();
                        searchYouTube(query).then(async (songs) => {
                            if (songs.length > 0) {
                                const senderName = await fetchDisplayName(sender);
                                const directUrl = await fetchStreamUrl(songs[0].id);
                                if (directUrl) {
                                    isTransitioning = false;
                                    userSongQueue.unshift({ ...songs[0], resolvedUrl: directUrl, requesterCid: sender, requesterName: senderName });
                                    playbackState.queueLength = userSongQueue.length;
                                    playNext(true);
                                } else {
                                    sendChat(`❌ Could not get audio for that track.`);
                                }
                            } else {
                                sendChat(`❌ Could not locate YouTube track.`);
                            }
                        }).catch(() => sendChat(`❌ Error playing track.`));
                    }
                    else if (text.startsWith('$add ')) {
                        const query = rawText.substring(5).trim();
                        searchYouTube(query).then(async (songs) => {
                            if (songs.length > 0) {
                                const senderName = await fetchDisplayName(sender);
                                const directUrl = await fetchStreamUrl(songs[0].id);
                                if (directUrl) {
                                    userSongQueue.push({ ...songs[0], resolvedUrl: directUrl, requesterCid: sender, requesterName: senderName });
                                    playbackState.queueLength = userSongQueue.length;
                                    sendChat(`✅ Queued: ${songs[0].title} (By ${senderName})`);
                                    if (!currentSong) playNext(false);
                                } else {
                                    sendChat(`❌ Could not get audio for that track.`);
                                }
                            } else {
                                sendChat(`❌ Could not locate YouTube track.`);
                            }
                        });
                    }
                    else if (text === '$next' || text === '$skip') {
                        sendChat('⏭️ Skipping track...');
                        isTransitioning = false;
                        playNext(true);
                    }
                    else if (text === '$clear') {
                        const count = userSongQueue.length;
                        userSongQueue = [];
                        playbackState.queueLength = 0;
                        sendChat(`🗑️ User queue cleared! (${count} songs removed). Auto-fill active.`);
                    }
                    else if (text === '$list') {
                        const list = userSongQueue.length === 0
                            ? 'Empty (Auto-fill active)'
                            : userSongQueue.slice(0, 5).map((s, i) => `${i + 1}. ${s.title}`).join('\n');
                        sendChat(`📋 Queue:\n${list}`);
                    }
                }
            }
        });

        wsConnection.on('close', () => {
            if (wsConnection) {
                wsConnection.removeAllListeners();
                try { wsConnection.terminate(); } catch (e) {}
            }
            setTimeout(connect, 5000);
        });

        wsConnection.on('error', () => {
            if (wsConnection) { try { wsConnection.terminate(); } catch (e) {} }
        });
    }

    const tokenRefreshInterval = setInterval(refreshHeaders, 30 * 60 * 1000);
    await connect();

    activeBots.push({
        wsConnection,
        maintenanceLoop,
        get myCid() { return botRef.myCid; },
        cleanup: () => {
            clearInterval(tokenRefreshInterval);
            clearInterval(maintenanceLoop);
            if (wsConnection) {
                wsConnection.removeAllListeners();
                try { wsConnection.terminate(); } catch (e) {}
            }
        }
    });
}

// Initializes both bots (Zero/Greeter and DJ)
async function initializeBots(g_user, g_pass, dj_user, dj_pass, roomId) {
    await createBot(g_user, g_pass, roomId, 'greeter');
    await createBot(dj_user, dj_pass, roomId, 'dj');
}

async function killBots() {
    activeBots.forEach((bot) => {
        if (bot.cleanup) bot.cleanup();
        else {
            clearInterval(bot.maintenanceLoop);
            if (bot.wsConnection) bot.wsConnection.terminate();
        }
    });
    activeBots = [];

    activeClients.forEach((client) => { try { client.destroy(); } catch (e) {} });
    activeClients.clear();

    if (currentFFmpegProcess) {
        safeKillProcess(currentFFmpegProcess);
        currentFFmpegProcess = null;
    }
    cleanHlsFolder();
}

process.once('SIGTERM', async () => { await killBots(); process.exit(0); });
process.once('SIGINT', async () => { await killBots(); process.exit(0); });

module.exports = {
    // bot control
    initializeBots, killBots, audioState, activeClients, playbackState, hlsDir,
    // YouTube engine (used by the optional /api routes in index.js)
    YTDLP_PATH, ytSearch, extractStreamUrl, extractFromQuery, parseVideoId,
    setCookies, clearCookies,
    getCookieInfo: () => ({ hasCookies: !!cookiesPath, cookieCount, updatedAt: cookiesUpdatedAt })
};
