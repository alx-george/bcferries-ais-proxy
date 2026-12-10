/**
 * proxy.js
 * --------
 * WebSocket proxy for BC Ferries live vessel tracking.
 * Runs on Render as a free Web Service.
 *
 * What it does:
 *   1. On boot: seeds in-memory cache from Supabase (instant data for first visitor)
 *   2. Connects to aisstream.io and subscribes to BCF vessel positions
 *   3. Forwards live positions to all connected browser WebSocket clients
 *   4. Upserts positions to Supabase every 30 seconds (persistence layer)
 *   5. Auto-reconnects to aisstream if connection drops
 *   6. Keep-alive ping prevents aisstream closing idle connections
 *
 * Environment variables (set in Render dashboard):
 *   AIS_API_KEY    — aisstream.io API key
 *   SUPABASE_URL   — https://xxxx.supabase.co
 *   SUPABASE_KEY   — service_role secret key (NOT anon key)
 *   PORT           — set automatically by Render
 */

const http      = require("http");
const https     = require("https");
const WebSocket = require("ws");

const PORT                  = process.env.PORT         || 3000;
const AIS_API_KEY           = process.env.AIS_API_KEY  || "";
const SUPABASE_URL          = process.env.SUPABASE_URL || "";
const SUPABASE_KEY          = process.env.SUPABASE_KEY || "";
const AIS_WS_URL            = "wss://stream.aisstream.io/v0/stream";
const SUPABASE_TABLE        = "vessel_positions";
const UPSERT_INTERVAL_MS    = 30000;
const RECONNECT_DELAY_MS    = 10000;
const KEEPALIVE_INTERVAL_MS = 25000;
const CONNECT_TIMEOUT_MS    = 60000;   // give up on a connect attempt that never opens (aisstream handshakes can take 15 s+)
const STALE_DATA_MS         = 5 * 60000; // no AIS message for this long = reconnect

// ---------------------------------------------------------------------------
// BCF fleet — MMSI -> name, verified current fleet May 2026.
// The name fills in when an AIS message arrives without a ShipName.
// ---------------------------------------------------------------------------
const BCF_FLEET = {
  "316001247": "QUEEN OF CAPILANO",
  "316001249": "QUEEN OF COQUITLAM",
  "316001248": "QUEEN OF COWICHAN",
  "316001252": "QUEEN OF CUMBERLAND",
  "316001255": "QUEEN OF NEW WESTMINSTER",
  "316001257": "QUEEN OF OAK BAY",
  "316001262": "QUEEN OF SURREY",
  "316001265": "QUINITSA",
  "316001266": "QUINSAM",
  "316030626": "SALISH EAGLE",
  "316047943": "SALISH HERON",
  "316030627": "SALISH ORCA",
  "316030628": "SALISH RAVEN",
  "316001267": "SKEENA QUEEN",
  "316001268": "SPIRIT OF BRITISH COLUMBIA",
  "316001269": "SPIRIT OF VANCOUVER ISLAND",
  "316001271": "TACHEK",
  "316030644": "BAYNES SOUND CONNECTOR",
  "316011409": "COASTAL CELEBRATION",
  "316011408": "COASTAL INSPIRATION",
  "316011407": "COASTAL RENAISSANCE",
  "316039863": "ISLAND AURORA",
  "316039864": "ISLAND DISCOVERY",
  "316047946": "ISLAND GWAWIS",
  "316047555": "ISLAND KWIGWIS",
  "316046934": "ISLAND K'ULUT'A",
  "316046819": "ISLAND NAGALIS",
  "316001236": "KAHLOKE",
  "316001235": "KLITSA",
  "316001237": "KWUNA",
  "316012774": "MALASPINA SKY",
  "316194000": "NORTHERN ADVENTURE",
  "316014054": "NORTHERN EXPEDITION",
  "316036676": "NORTHERN SEA WOLF",
  "316009547": "PUNE'LUXUTTH",
  "316001244": "QUADRA QUEEN II",
  "316001245": "QUEEN OF ALBERNI",
};
const BCF_MMSIS = Object.keys(BCF_FLEET);

const NAV_STATUS = {
  0:"Under way using engine", 1:"At anchor", 2:"Not under command",
  3:"Restricted manoeuvrability", 4:"Constrained by draught",
  5:"Moored", 6:"Aground", 7:"Engaged in fishing",
  8:"Under way sailing", 15:"Not defined",
};

// ---------------------------------------------------------------------------
// In-memory vessel cache  { mmsi -> vessel object }
// ---------------------------------------------------------------------------
const vesselCache = {};
// MMSIs with a new AIS position since the last Supabase upsert
const dirtyMmsis = new Set();
let lastAisMessageAt = 0;

// ---------------------------------------------------------------------------
// Supabase helpers — raw HTTPS, no SDK needed
// ---------------------------------------------------------------------------
function supabaseRequest(method, path, body) {
  return new Promise((resolve) => {
    if (!SUPABASE_URL || !SUPABASE_KEY) { resolve(null); return; }
    const url     = new URL(SUPABASE_URL);
    const options = {
      hostname: url.hostname,
      path:     `/rest/v1/${path}`,
      method,
      headers: {
        "apikey":        SUPABASE_KEY,
        "Authorization": `Bearer ${SUPABASE_KEY}`,
        "Content-Type":  "application/json",
        "Prefer":        method === "POST" ? "resolution=merge-duplicates" : "",
      },
    };
    const req = https.request(options, (res) => {
      let data = "";
      res.on("data", chunk => data += chunk);
      res.on("end", () => {
        try { resolve(data ? JSON.parse(data) : null); }
        catch { resolve(null); }
      });
    });
    req.on("error", (e) => {
      console.error(`Supabase error: ${e.message}`);
      resolve(null);
    });
    if (body) req.write(JSON.stringify(body));
    req.end();
  });
}

async function seedFromSupabase() {
  if (!SUPABASE_URL || !SUPABASE_KEY) {
    console.log("Supabase not configured — starting with empty cache");
    return;
  }
  console.log("Seeding vessel cache from Supabase...");
  const rows = await supabaseRequest("GET", `${SUPABASE_TABLE}?select=*&limit=100`);
  if (Array.isArray(rows) && rows.length > 0) {
    // Keep each row's own updated_at as its position time, so a reloaded
    // position is never re-stamped as fresh
    rows.forEach(row => {
      vesselCache[row.mmsi] = {
        ...row,
        name: row.name || BCF_FLEET[String(row.mmsi)] || null,
        timestamp: row.updated_at || null,
      };
    });
    const newest = rows.map(r => r.updated_at).filter(Boolean).sort().pop();
    console.log(`Seeded ${rows.length} vessels from Supabase (newest position ${newest || "unknown"})`);
  } else {
    console.log("Supabase empty — starting with empty cache");
  }
}

// Writes only vessels with a new AIS position since the last upsert.
// updated_at is the time that position was received, never the upsert time.
async function upsertToSupabase() {
  if (!dirtyMmsis.size || !SUPABASE_URL || !SUPABASE_KEY) return;
  const vessels = [...dirtyMmsis].map(m => vesselCache[m]).filter(v => v && v.timestamp);
  dirtyMmsis.clear();
  if (!vessels.length) return;
  const rows = vessels.map(v => ({
    mmsi:       v.mmsi,
    name:       v.name,
    lat:        v.lat,
    lon:        v.lon,
    sog:        v.sog,
    cog:        v.cog,
    heading:    v.heading,
    nav_status: v.nav_status,
    updated_at: v.timestamp,
  }));
  const result = await supabaseRequest("POST", `${SUPABASE_TABLE}?on_conflict=mmsi`, rows);
  if (result && !Array.isArray(result) && (result.code || result.message)) {
    // Failed write: retry these vessels next time
    vessels.forEach(v => dirtyMmsis.add(String(v.mmsi)));
    console.error(`Supabase upsert failed: ${result.message || result.code}`);
    return;
  }
  console.log(`[${new Date().toISOString()}] Upserted ${rows.length} vessels to Supabase`);
}

// ---------------------------------------------------------------------------
// HTTP server — health check + status page
// ---------------------------------------------------------------------------
const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Content-Type", "application/json");
  res.writeHead(200);
  res.end(JSON.stringify({
    status:        "ok",
    service:       "BC Ferries AIS Proxy",
    vessels:       Object.keys(vesselCache).length,
    clients:       wss ? wss.clients.size : 0,
    ais_connected: aisSocket ? aisSocket.readyState === WebSocket.OPEN : false,
    uptime_s:      Math.floor(process.uptime()),
    last_ais_message_at: lastAisMessageAt ? new Date(lastAisMessageAt).toISOString() : null,
    newest_position_at:  newestPositionAt(),
    next_connect_at:     nextConnectAt > Date.now() ? new Date(nextConnectAt).toISOString() : null,
    failed_attempts:     failedAttempts,
    updated_at:    new Date().toISOString(),
  }, null, 2));
});

// ---------------------------------------------------------------------------
// WebSocket server — browser clients connect here
// ---------------------------------------------------------------------------
const wss = new WebSocket.Server({ server });

wss.on("connection", (browserSocket, req) => {
  const ip = req.headers["x-forwarded-for"] || req.socket.remoteAddress || "unknown";
  console.log(`[${new Date().toISOString()}] Browser connected (${ip}) — clients: ${wss.clients.size}`);

  // Send snapshot of all cached positions immediately
  const cached = Object.values(vesselCache);
  browserSocket.send(JSON.stringify({
    type:       "snapshot",
    vessels:    cached,
    count:      cached.length,
    updated_at: newestPositionAt() || new Date().toISOString(),
  }));

  // Send AIS connection status
  browserSocket.send(JSON.stringify({
    type:   "status",
    status: aisSocket && aisSocket.readyState === WebSocket.OPEN ? "connected" : "connecting",
  }));

  connectToAisstream();

  browserSocket.on("close", () => {
    console.log(`[${new Date().toISOString()}] Browser disconnected — remaining: ${wss.clients.size}`);
  });
  browserSocket.on("error", () => {});
});

// ---------------------------------------------------------------------------
// aisstream.io connection with auto-reconnect
// ---------------------------------------------------------------------------
let aisSocket      = null;
let aisConnecting  = false;
let reconnectTimer = null;
let keepaliveTimer = null;
let connectTimer   = null;

// Backoff: each failed attempt (no AIS message received) doubles the wait,
// up to 15 min. A 429 from aisstream means too many attempts, so it starts
// at 2 min. One received message resets it.
const BACKOFF_MAX_MS     = 15 * 60000;
const BACKOFF_429_MIN_MS = 2 * 60000;
let failedAttempts  = 0;
let rateLimitHits   = 0;       // consecutive 429s
let rateLimited     = false;
let gotMessage      = false;   // this connection delivered at least one message
let nextConnectAt   = 0;       // no attempt before this time (visitors included)

function nextReconnectDelay() {
  if (gotMessage) { failedAttempts = 0; rateLimitHits = 0; return RECONNECT_DELAY_MS; }
  failedAttempts++;
  let delay = RECONNECT_DELAY_MS * 2 ** (failedAttempts - 1);
  if (rateLimited) {
    rateLimitHits++;
    delay = Math.max(delay, BACKOFF_429_MIN_MS * 2 ** (rateLimitHits - 1));   // 2, 4, 8, 15 min
  }
  delay = Math.min(delay, BACKOFF_MAX_MS);
  return Math.round(delay * (0.9 + Math.random() * 0.2));   // ±10% jitter
}

function newestPositionAt() {
  let newest = null;
  for (const v of Object.values(vesselCache)) {
    if (v.timestamp && (!newest || v.timestamp > newest)) newest = v.timestamp;
  }
  return newest;
}

function connectToAisstream() {
  if (aisConnecting || (aisSocket && aisSocket.readyState === WebSocket.OPEN)) return;
  if (!AIS_API_KEY) { console.error("AIS_API_KEY not set"); return; }
  // In backoff: the scheduled reconnect will run; a visitor must not jump the queue
  if (Date.now() < nextConnectAt) return;

  clearTimeout(reconnectTimer);
  aisConnecting = true;
  rateLimited = false;
  gotMessage  = false;
  console.log(`[${new Date().toISOString()}] Connecting to aisstream.io...`);

  const socket = new WebSocket(AIS_WS_URL);
  aisSocket = socket;

  // A connect attempt that neither opens nor closes would otherwise leave
  // aisConnecting stuck at true and block every later reconnect
  clearTimeout(connectTimer);
  connectTimer = setTimeout(() => {
    if (socket.readyState !== WebSocket.OPEN) {
      console.error(`[${new Date().toISOString()}] aisstream connect timed out after ${CONNECT_TIMEOUT_MS / 1000}s`);
      socket.terminate();   // fires "close", which schedules the reconnect
    }
  }, CONNECT_TIMEOUT_MS);

  socket.on("open", () => {
    clearTimeout(connectTimer);
    aisConnecting = false;
    lastAisMessageAt = Date.now();   // start the stale-data clock from the connect
    console.log(`[${new Date().toISOString()}] Connected. Subscribing to ${BCF_MMSIS.length} BCF vessels...`);

    socket.send(JSON.stringify({
      APIkey:             AIS_API_KEY,
      BoundingBoxes:      [[[47.5, -133.0], [55.5, -122.0]]],
      FiltersShipMMSI:    BCF_MMSIS,
      FilterMessageTypes: ["PositionReport", "StandardClassBPositionReport"],
    }));

    // Keep-alive ping every 25s; also reconnect if the stream has gone quiet
    // (an open socket that no longer delivers messages)
    clearInterval(keepaliveTimer);
    keepaliveTimer = setInterval(() => {
      if (socket.readyState !== WebSocket.OPEN) return;
      if (Date.now() - lastAisMessageAt > STALE_DATA_MS) {
        console.error(`[${new Date().toISOString()}] No AIS messages for ${STALE_DATA_MS / 60000} min, reconnecting`);
        socket.terminate();
        return;
      }
      socket.ping();
    }, KEEPALIVE_INTERVAL_MS);

    broadcast({ type: "status", status: "connected" });
  });

  socket.on("message", (raw) => {
    try {
      const msg     = JSON.parse(raw);
      if (msg.error) { console.error(`aisstream error message: ${msg.error}`); return; }
      const msgType = msg.MessageType;
      if (!msgType) return;
      lastAisMessageAt = Date.now();
      gotMessage = true;

      const meta = msg.MetaData  || {};
      const body = (msg.Message  || {})[msgType] || {};
      const mmsi = parseInt(meta.MMSI || body.UserId || 0);
      if (!mmsi) return;

      const lat = meta.latitude  ?? body.Latitude;
      const lon = meta.longitude ?? body.Longitude;
      if (lat == null || lon == null) return;
      if (lat === 0   && lon === 0)   return;
      if (lat < 47    || lat > 56)    return;
      if (lon < -134  || lon > -121)  return;

      let sog     = body.Sog;
      let cog     = body.Cog;
      let heading = body.TrueHeading;
      if (sog     != null && sog     > 102) sog     = null;
      if (cog     != null && cog     > 360) cog     = null;
      if (heading != null && heading > 360) heading = null;

      // An empty ShipName must not wipe out a name we already know
      const vessel = {
        mmsi,
        name:       (meta.ShipName || "").trim().replace(/\s+/g, " ")
                      || (vesselCache[mmsi] && vesselCache[mmsi].name)
                      || BCF_FLEET[String(mmsi)]
                      || null,
        lat:        +lat.toFixed(6),
        lon:        +lon.toFixed(6),
        sog:        sog     != null ? +sog.toFixed(1)     : null,
        cog:        cog     != null ? +cog.toFixed(1)     : null,
        heading:    heading != null ? Math.round(heading) : null,
        nav_status: NAV_STATUS[body.NavigationalStatus ?? 15] || "Unknown",
        timestamp:  new Date().toISOString(),
      };

      vesselCache[mmsi] = vessel;
      dirtyMmsis.add(String(mmsi));
      broadcast({ type: "position", vessel });

      console.log(`  ${String(vessel.name || mmsi).padEnd(34)} @ ${vessel.lat},${vessel.lon}  SOG ${vessel.sog ?? "--"}`);

    } catch (e) { /* ignore malformed */ }
  });

  socket.on("pong", () => { /* alive */ });

  socket.on("close", (code) => {
    clearTimeout(connectTimer);
    clearInterval(keepaliveTimer);
    if (aisSocket !== socket) return;   // an older socket closing late
    aisConnecting = false;
    const delay = nextReconnectDelay();
    nextConnectAt = Date.now() + delay;
    console.log(`[${new Date().toISOString()}] aisstream disconnected (${code})${rateLimited ? " [rate limited, 429]" : ""}. ` +
                `Reconnecting in ${Math.round(delay / 1000)}s (failed attempts: ${failedAttempts})...`);
    broadcast({ type: "status", status: "reconnecting" });
    clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(connectToAisstream, delay);
  });

  // ws always emits "close" after "error", so the reconnect happens there
  socket.on("error", (err) => {
    if (/\b429\b/.test(err.message)) rateLimited = true;
    console.error(`[${new Date().toISOString()}] aisstream error: ${err.message}`);
  });
}

function broadcast(obj) {
  const payload = JSON.stringify(obj);
  wss.clients.forEach(c => {
    if (c.readyState === WebSocket.OPEN) c.send(payload);
  });
}

// ---------------------------------------------------------------------------
// Supabase upsert on interval
// ---------------------------------------------------------------------------
setInterval(upsertToSupabase, UPSERT_INTERVAL_MS);

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------
async function boot() {
  console.log("=".repeat(60));
  console.log("BC Ferries AIS Proxy");
  console.log("=".repeat(60));
  console.log(`AIS_API_KEY  : ${AIS_API_KEY  ? "set" : "NOT SET -- proxy will not receive data"}`);
  console.log(`SUPABASE_URL : ${SUPABASE_URL || "NOT SET -- no persistence"}`);
  console.log(`SUPABASE_KEY : ${SUPABASE_KEY ? "set" : "NOT SET -- no persistence"}`);
  console.log("=".repeat(60));

  await seedFromSupabase();

  server.listen(PORT, () => {
    console.log(`[${new Date().toISOString()}] Listening on port ${PORT}`);
  });

  connectToAisstream();
}

boot();
