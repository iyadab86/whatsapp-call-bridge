/**
 * WhatsApp Business Calling API  <->  Odoo Softphone  bridge
 * ---------------------------------------------------------
 * This server sits between Meta and your browser softphone.
 *
 *  Meta (WhatsApp)  --webhook(SDP offer)-->  Odoo  --forwards-->  THIS BRIDGE
 *        ^                                                            |
 *        |  pre_accept / accept / terminate (Graph API)              | Socket.IO
 *        |                                                            v
 *        +--------------- audio (WebRTC/SRTP) ----------------->  Agent browser
 *
 * It implements EXACTLY the contract the two Odoo modules expect
 * (whatsapp_meta + whatsapp_softphone). Do NOT rename any of the
 * events / endpoints / payloads below — Odoo depends on them verbatim.
 *
 *   HTTP  (called BY Odoo):
 *     GET  /health          -> { activeCalls, uptime }
 *     POST /webhook/calls   -> Meta call payload (header X-Bridge-Secret)
 *
 *   Socket.IO  (with the browser softphone):
 *     emit  -> incoming_call {callId, callerPhone, callerName}
 *     emit  -> call_taken {callId, agentSocketId, agentName}  (others stop ringing)
 *     emit  -> call_accepted {callId, sdpAnswer}             (winner only)
 *     emit  -> outbound_prepared {sdpAnswer}
 *     emit  -> outbound_ringing {callId}
 *     emit  -> call_ended {reason, duration}
 *     emit  -> ice_candidate {source:'br', candidate}
 *     emit  -> error {message}
 *     recv  <- accept_call {callId, browserSdp, agentName?}
 *     recv  <- decline_call {callId}   (this agent only — does NOT hang up Meta)
 *     recv  <- end_call {callId}      (active agent hangs up)
 *     recv  <- ice_candidate {callId, candidate}
 *     recv  <- start_outbound_call {to, browserSdp}
 *     recv  <- agent_hello {name?}
 *
 *   HTTP  (called back INTO Odoo, JSON-RPC 2.0):
 *     POST {ODOO_URL}/whatsapp/call_ended      (logs the call in wa.meta.call)
 *     POST {ODOO_URL}/whatsapp/call_recording  (attaches WAV after the call)
 */

require('dotenv').config();

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const {
  RTCPeerConnection,
  RTCSessionDescription,
  RTCIceCandidate,
  nonstandard,
} = require('@roamhq/wrtc');
const { RTCAudioSource, RTCAudioSink } = nonstandard;

// ── Config ──────────────────────────────────────────────────────────────
// Render (and most PaaS hosts) inject the port to bind to via $PORT.
// Fall back to BRIDGE_PORT, then 3001 for local runs.
const PORT        = parseInt(process.env.PORT || process.env.BRIDGE_PORT || '3001', 10);
const SECRET      = process.env.BRIDGE_SECRET || '';
const ODOO_URL    = (process.env.ODOO_URL || '').replace(/\/+$/, '');
const TOKEN       = process.env.WHATSAPP_TOKEN || '';
const PHONE_ID    = process.env.WHATSAPP_PHONE_NUMBER_ID || '';
const VER         = process.env.GRAPH_API_VERSION || 'v21.0';

// ── Startup validation ──────────────────────────────────────────────────
// Fail loudly (and early) if a required value is missing, so a mis-configured
// deploy is obvious in the logs instead of failing silently on the first call.
function validateEnv() {
  const required = {
    BRIDGE_SECRET: SECRET,
    ODOO_URL,
    WHATSAPP_TOKEN: TOKEN,
    WHATSAPP_PHONE_NUMBER_ID: PHONE_ID,
    GRAPH_API_VERSION: VER,
  };
  const missing = Object.entries(required)
    .filter(([, v]) => !v || String(v).trim() === '')
    .map(([k]) => k);

  if (missing.length) {
    log('FATAL: missing required environment variable(s):', missing.join(', '));
    log('       Set them in your host (Render → Environment) or in a local .env file.');
    log('       See .env.example for what each value is and where to get it.');
    process.exit(1);
  }
}

const iceServers = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
];
// Optional TURN server (STRONGLY recommended for real networks / NAT).
if (process.env.TURN_URL) {
  iceServers.push({
    urls: process.env.TURN_URL,
    username: process.env.TURN_USERNAME || '',
    credential: process.env.TURN_PASSWORD || '',
  });
}

const STARTED = Date.now();
const calls = new Map(); // callId -> { pcMeta, pcBrowser, sinks, from, direction, answeredAt, metaOffer, callerName, claimedBy, ... }
const agents = new Map(); // socket.id -> { name, connectedAt }
// Recently ended callIds — ignore ghost reconnects / late agent_hello replays.
const recentlyEnded = new Map(); // callId -> endedAt ms
const RECENTLY_ENDED_TTL_MS = 5 * 60 * 1000;
// How long all agents may ring before we give up (Meta terminate).
const RING_TIMEOUT_MS = parseInt(process.env.RING_TIMEOUT_MS || '45000', 10);
// [callfix] How long the answering agent's browser audio may take to connect
// before we give up. Meta's "accept" is only sent once it has connected.
const AGENT_MEDIA_TIMEOUT_MS = parseInt(process.env.AGENT_MEDIA_TIMEOUT_MS || '10000', 10);

function markCallEnded(callId) {
  if (!callId) return;
  recentlyEnded.set(callId, Date.now());
  if (recentlyEnded.size > 200) {
    const cutoff = Date.now() - RECENTLY_ENDED_TTL_MS;
    for (const [id, at] of recentlyEnded.entries()) {
      if (at < cutoff) recentlyEnded.delete(id);
    }
  }
}

function wasRecentlyEnded(callId) {
  if (!callId) return false;
  const at = recentlyEnded.get(callId);
  if (!at) return false;
  if (Date.now() - at > RECENTLY_ENDED_TTL_MS) {
    recentlyEnded.delete(callId);
    return false;
  }
  return true;
}

// ── Tiny logger ─────────────────────────────────────────────────────────
function log(...a) {
  console.log(new Date().toISOString(), '|', ...a);
}

// Treat tabs from the same browser profile as one ringing desk. Pick the
// focused/visible tab so opening Odoo in several tabs does not create several
// independent ringtones for the same agent.
function ringingAgentSockets() {
  const groups = new Map();
  for (const [socketId, agent] of agents.entries()) {
    const socket = io?.sockets?.sockets?.get(socketId);
    if (!socket) continue;
    const key = agent.clientId || socketId;
    const score = (agent.focused ? 2 : 0) + (agent.visible ? 1 : 0);
    const current = groups.get(key);
    if (
      !current
      || score > current.score
      || (score === current.score && agent.updatedAt > current.agent.updatedAt)
    ) {
      groups.set(key, { socket, agent, score });
    }
  }
  return [...groups.values()].map((entry) => entry.socket);
}

/** Socket ids currently owning a live (claimed) call. */
function busySocketIds(exceptCallId = null) {
  const busy = new Set();
  for (const call of calls.values()) {
    if (!call.claimedBy) continue;
    if (exceptCallId && call.metaCallId === exceptCallId) continue;
    busy.add(call.claimedBy);
  }
  return busy;
}

/**
 * Ring EVERY free agent desk with a full incoming_call (so they can answer in
 * parallel). Busy desks get a waiting_call only — they must not block others.
 */
function emitIncomingCall(call) {
  const payload = {
    callId: call.metaCallId,
    callerPhone: call.from,
    callerName: call.callerName,
  };
  const busyIds = busySocketIds(call.metaCallId);
  const desks = ringingAgentSockets();
  const selectedIds = new Set(desks.map((socket) => socket.id));

  let freeCount = 0;
  let busyCount = 0;
  for (const socket of desks) {
    if (busyIds.has(socket.id)) {
      busyCount += 1;
      socket.emit('waiting_call', payload);
      // Also send incoming_call with queued flag for older softphone builds
      socket.emit('incoming_call', { ...payload, queued: true });
    } else {
      freeCount += 1;
      socket.emit('incoming_call', { ...payload, queued: false });
    }
  }
  log(
    'Ringing call', call.metaCallId,
    `— free desks=${freeCount} busy desks=${busyCount} (parallel OK)`,
  );

  // Only silence tabs this call actually rang before (the ring moved to another
  // tab of the same browser). Tabs never rung get nothing: a stop_ringing made
  // older softphone code tell the ringing tab that the call had ended.
  const rangBefore = call.rangSocketIds || new Set();
  for (const socketId of rangBefore) {
    if (!selectedIds.has(socketId)) {
      io?.sockets?.sockets?.get(socketId)?.emit('stop_ringing', {
        callId: call.metaCallId,
      });
    }
  }
  call.rangSocketIds = selectedIds;
}

// ── Express + Socket.IO ─────────────────────────────────────────────────
const app = express();
app.use(express.json({ limit: '25mb' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  // socket.io serves its browser client at /socket.io/socket.io.js by default,
  // which is what softphone.js loads.
});

// ── Health (Odoo "Test Bridge" button hits this) ────────────────────────
// recording:true proves Render is on the build that uploads call recordings.
const BRIDGE_BUILD = 'multinumber-v10-2026-12-01';
app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    build: BRIDGE_BUILD,
    recording: true,
    activeCalls: calls.size,
    uptime: Math.round((Date.now() - STARTED) / 1000),
  });
});

// ── Meta call events, forwarded to us by the Odoo whatsapp_meta webhook ──
app.post('/webhook/calls', (req, res) => {
  if (SECRET && req.get('X-Bridge-Secret') !== SECRET) {
    log('webhook/calls REJECTED: bad X-Bridge-Secret');
    return res.status(403).send('forbidden');
  }
  const payload = req.body || {};
  try {
    for (const entry of payload.entry || []) {
      for (const change of entry.changes || []) {
        if (change.field !== 'calls') continue;
        const value = change.value || {};
        const contacts = value.contacts || [];
        const callerName = contacts[0]?.profile?.name || '';
        // Which of our WhatsApp numbers the customer called. Meta only lets
        // a call be answered through that same number.
        const business = {
          phoneId: value.metadata?.phone_number_id || '',
          display: value.metadata?.display_phone_number || '',
        };
        for (const c of value.calls || []) {
          handleMetaCallEvent(c, callerName, business);
        }
        // Business-initiated call progress (RINGING / ACCEPTED / REJECTED)
        for (const s of value.statuses || []) {
          if (s.type === 'call' || s.status) handleCallStatus(s);
        }
      }
    }
  } catch (e) {
    log('webhook/calls parse error:', e.message);
  }
  // Always 200 quickly so Meta/Odoo don't retry.
  res.status(200).send('OK');
});

function handleMetaCallEvent(c, callerName, business = {}) {
  const event = c.event;
  const callId = c.id;
  const direction = String(c.direction || '').toUpperCase();
  const sdpType = c.session?.sdp_type;
  const existing = callId ? calls.get(callId) : null;

  // ── Business-initiated outbound: Meta sends event=connect with SDP ANSWER.
  //    OLD BUG: we treated every "connect" as inbound, overwrote the outbound
  //    call in the map, and never applied the answer → phone never rang.
  if (
    event === 'connect' &&
    (existing?.direction === 'outbound' ||
      direction === 'BUSINESS_INITIATED' ||
      sdpType === 'answer')
  ) {
    log('Outbound CONNECT/SDP answer', callId, 'dir=', direction || existing?.direction, 'sdp=', sdpType);
    if (!existing) {
      log('Outbound connect for unknown callId — ignoring', callId);
      return;
    }
    if (c.session?.sdp && existing.pcMeta) {
      existing.pcMeta
        .setRemoteDescription(new RTCSessionDescription({ type: 'answer', sdp: c.session.sdp }))
        .then(() => {
          log('Outbound Meta SDP answer applied', callId);
          const sock = [...(io?.sockets?.sockets?.values?.() || [])]
            .find((s) => s.id === existing.claimedBy);
          if (sock) sock.emit('outbound_meta_connected', { callId });
          else io.emit('outbound_meta_connected', { callId });
        })
        .catch((e) => log('outbound setRemote failed:', e.message));
    }
    return;
  }

  if (event === 'connect') {
    // Meta/Odoo may retry an identical webhook. Recreating the call here loses
    // its claim/timers and makes browser tabs ring again after it was answered.
    if (existing?.direction === 'inbound') {
      log('Duplicate inbound CONNECT ignored', callId);
      return;
    }
    if (wasRecentlyEnded(callId)) {
      log('Ignoring CONNECT for recently-ended call', callId);
      return;
    }
    // Inbound: a WhatsApp user is calling the business number.
    // c.session.sdp is Meta's SDP OFFER; c.session.sdp_type === 'offer'
    const call = {
      metaCallId: callId,
      from: c.from,
      to: c.to,
      direction: 'inbound',
      callerName,
      phoneId: business.phoneId || PHONE_ID,
      businessNumber: business.display || '',
      metaOffer: c.session?.sdp,
      createdAt: Date.now(),
      answeredAt: null,
      claimedBy: null,
      agentName: '',
      declinedBy: new Set(),
      ringTimer: null,
    };
    calls.set(callId, call);
    log('INCOMING call', callId, 'from', c.from, `(${callerName || 'unknown'})`,
      'to', call.businessNumber || call.phoneId, `— ringing ${agents.size} agent(s)`);
    emitIncomingCall(call);

    // Bridge-owned timeout so one agent's local timer cannot hang up for everyone.
    call.ringTimer = setTimeout(() => {
      const still = calls.get(callId);
      if (still && !still.claimedBy) {
        log('Ring timeout — no agent answered', callId);
        metaCallAction(callId, 'terminate').catch(() => {});
        endCall(callId, 'no_answer');
      }
    }, RING_TIMEOUT_MS);
    return;
  }

  if (event === 'terminate') {
    log('Meta TERMINATED call', callId);
    endCall(callId, 'WA peer disconnected');
    return;
  }

  // Legacy fallback: outbound answer without connect classification
  if (existing && existing.direction === 'outbound' && c.session?.sdp && existing.pcMeta) {
    log('Outbound SDP (fallback) for', callId);
    existing.pcMeta
      .setRemoteDescription(new RTCSessionDescription({ type: 'answer', sdp: c.session.sdp }))
      .catch((e) => log('outbound setRemote failed:', e.message));
  }
}

function handleCallStatus(status) {
  // Meta status webhooks: RINGING / ACCEPTED / REJECTED
  const callId = status.id;
  const st = String(status.status || '').toUpperCase();
  const call = calls.get(callId);
  log('Call status', callId, st);
  if (!call) return;
  if (st === 'RINGING') {
    io.emit('outbound_ringing', { callId });
  } else if (st === 'ACCEPTED') {
    call.answeredAt = call.answeredAt || Date.now();
    io.emit('outbound_accepted', { callId });
  } else if (st === 'REJECTED') {
    endCall(callId, 'rejected');
  }
}

// ── WebRTC helpers ──────────────────────────────────────────────────────
// Meta's calling stack expects the DTLS role "active" in our answer.
function forceActiveSetup(sdp) {
  return sdp.replace(/a=setup:actpass/g, 'a=setup:active');
}

// Meta expects a fully-gathered (non-trickle) SDP, so wait for ICE to finish.
function waitIceComplete(pc, timeoutMs = 3000) {
  return new Promise((resolve) => {
    if (pc.iceGatheringState === 'complete') return resolve();
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      try { pc.removeEventListener('icegatheringstatechange', check); } catch {}
      resolve();
    };
    const check = () => { if (pc.iceGatheringState === 'complete') finish(); };
    try { pc.addEventListener('icegatheringstatechange', check); } catch {}
    setTimeout(finish, timeoutMs); // safety fallback
  });
}

// [callfix] Resolve true once the agent's browser leg is connected, false on
// failure or timeout. Polls both state fields: wrtc builds differ in which
// one they keep up to date.
function waitPeerConnected(pc, timeoutMs) {
  return new Promise((resolve) => {
    const started = Date.now();
    const timer = setInterval(() => {
      const conn = pc.connectionState;
      const ice = pc.iceConnectionState;
      if (conn === 'connected' || ice === 'connected' || ice === 'completed') {
        clearInterval(timer);
        resolve(true);
      } else if (conn === 'failed' || conn === 'closed' || ice === 'failed' || ice === 'closed'
        || Date.now() - started > timeoutMs) {
        clearInterval(timer);
        resolve(false);
      }
    }, 200);
  });
}

// Keep addTrack simple — MediaStream wrappers have caused SDP/accept issues
// on some @roamhq/wrtc builds. Softphone already rebuilds streams on ontrack.
function addAudioTrack(pc, track) {
  pc.addTrack(track);
}

// Cap ~20 min @ 48 kHz mono Int16 to avoid OOM on long calls
const MAX_REC_SAMPLES = 48_000 * 60 * 20;

function ensureCallRecorder(call) {
  if (!call.rec) {
    call.rec = { customer: [], agent: [], sampleRate: 0, samples: 0 };
  }
  return call.rec;
}

function asInt16Samples(samples) {
  if (!samples || !samples.length) return null;
  if (samples instanceof Int16Array) return samples;
  if (samples instanceof Float32Array) {
    const out = new Int16Array(samples.length);
    for (let i = 0; i < samples.length; i++) {
      const v = samples[i];
      out[i] = Math.abs(v) <= 1
        ? Math.max(-32768, Math.min(32767, Math.round(v * 32767)))
        : Math.max(-32768, Math.min(32767, Math.round(v)));
    }
    return out;
  }
  return Int16Array.from(samples);
}

function appendRecSamples(call, side, samples, sampleRate) {
  const pcm = asInt16Samples(samples);
  if (!call || !pcm || !pcm.length) return;
  const rec = ensureCallRecorder(call);
  if (!rec.sampleRate) rec.sampleRate = sampleRate || 48000;
  if (rec.samples >= MAX_REC_SAMPLES) return;
  const room = MAX_REC_SAMPLES - rec.samples;
  const take = pcm.length > room ? pcm.subarray(0, room) : pcm;
  // Copy — wrtc may reuse the underlying buffer
  rec[side].push(Int16Array.from(take));
  rec.samples += take.length;
}

function concatInt16(chunks) {
  let n = 0;
  for (const c of chunks) n += c.length;
  const out = new Int16Array(n);
  let o = 0;
  for (const c of chunks) {
    out.set(c, o);
    o += c.length;
  }
  return out;
}

function mixMonoPcm(a, b) {
  const n = Math.max(a.length, b.length);
  const out = new Int16Array(n);
  for (let i = 0; i < n; i++) {
    const av = i < a.length ? a[i] : 0;
    const bv = i < b.length ? b[i] : 0;
    const s = (av + bv) / 2;
    out[i] = s > 32767 ? 32767 : s < -32768 ? -32768 : s;
  }
  return out;
}

function pcmToWavBase64(samples, sampleRate) {
  const dataSize = samples.length * 2;
  const buf = Buffer.alloc(44 + dataSize);
  buf.write('RIFF', 0);
  buf.writeUInt32LE(36 + dataSize, 4);
  buf.write('WAVE', 8);
  buf.write('fmt ', 12);
  buf.writeUInt32LE(16, 16);
  buf.writeUInt16LE(1, 20);
  buf.writeUInt16LE(1, 22);
  buf.writeUInt32LE(sampleRate, 24);
  buf.writeUInt32LE(sampleRate * 2, 28);
  buf.writeUInt16LE(2, 32);
  buf.writeUInt16LE(16, 34);
  buf.write('data', 36);
  buf.writeUInt32LE(dataSize, 40);
  for (let i = 0; i < samples.length; i++) {
    buf.writeInt16LE(samples[i], 44 + i * 2);
  }
  return buf.toString('base64');
}

// Wire raw PCM audio from one peer's incoming track into the other peer.
// Browser mics are often stereo 48 kHz; Meta/wrtc RTCAudioSource expects
// mono 10 ms frames. Passing stereo through throws and was previously
// swallowed → one-way audio (agent hears customer, customer hears silence).
// Optional onPcm(monoSamples, sampleRate) is used only for call recording.
function pipe(track, destSource, onPcm) {
  const sink = new RTCAudioSink(track);
  let pending = new Int16Array(0);
  let pendingRate = 0;
  let errCount = 0;

  sink.ondata = (data) => {
    try {
      const sampleRate = data.sampleRate || 48000;
      const channelCount = data.channelCount || 1;
      let samples = asInt16Samples(data.samples);
      if (!samples || !samples.length) return;

      // Downmix to mono if needed
      if (channelCount > 1) {
        const frames = data.numberOfFrames || Math.floor(samples.length / channelCount);
        const mono = new Int16Array(frames);
        for (let i = 0; i < frames; i++) {
          let sum = 0;
          for (let c = 0; c < channelCount; c++) {
            sum += samples[i * channelCount + c] || 0;
          }
          mono[i] = sum / channelCount;
        }
        samples = mono;
      }

      if (typeof onPcm === 'function') {
        try { onPcm(samples, sampleRate); } catch {}
      }

      // RTCAudioSource requires exactly 10 ms of samples per onData call
      const frameSize = Math.max(1, Math.floor(sampleRate / 100));
      if (pendingRate && pendingRate !== sampleRate) {
        pending = new Int16Array(0);
      }
      pendingRate = sampleRate;

      const merged = new Int16Array(pending.length + samples.length);
      merged.set(pending, 0);
      merged.set(samples, pending.length);
      pending = merged;

      while (pending.length >= frameSize) {
        const chunk = pending.subarray(0, frameSize);
        pending = pending.subarray(frameSize);
        destSource.onData({
          samples: chunk,
          sampleRate,
          bitsPerSample: 16,
          channelCount: 1,
          numberOfFrames: frameSize,
        });
      }
    } catch (e) {
      if (errCount < 5) {
        errCount += 1;
        log('audio pipe onData error:', e.message || e);
      }
    }
  };
  return sink;
}

function metaErrorMessage(j) {
  const err = j?.error;
  if (!err) return '';
  // e.g. "acid.XXX not found or already ended"
  return err.message || err.error_user_msg || err.error_data?.details || JSON.stringify(err);
}

function isDeadCallError(msg) {
  return /not found|already ended|invalid call|no longer available/i.test(String(msg || ''));
}

// ── Call Meta Graph API to control the call (pre_accept / accept / terminate)
// The business number a call belongs to: the number the customer called
// (inbound) or the one we called from (outbound). Falls back to the
// configured default number for calls created before this was tracked.
function phoneIdForCall(callId) {
  return calls.get(callId)?.phoneId || PHONE_ID;
}

async function metaCallAction(callId, action, sdpAnswer) {
  const phoneId = phoneIdForCall(callId);
  if (!TOKEN || !phoneId) throw new Error('WHATSAPP_TOKEN / PHONE_NUMBER_ID not set');
  const body = { messaging_product: 'whatsapp', call_id: callId, action };
  if (sdpAnswer) body.session = { sdp_type: 'answer', sdp: sdpAnswer };

  const r = await fetch(`https://graph.facebook.com/${VER}/${phoneId}/calls`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) {
    const detail = metaErrorMessage(j) || `HTTP ${r.status}`;
    log(`Meta ${action} FAILED (${r.status}):`, JSON.stringify(j));
    throw new Error(`meta ${action} failed: ${detail}`);
  }
  log(`Meta ${action} OK`);
  return j;
}

// ── Inbound: agent clicked Accept (first claim wins) ────────────────────
async function handleAccept(socket, { callId, browserSdp, agentName }) {
  const call = calls.get(callId);
  if (!call) return socket.emit('error', { message: 'Unknown or expired call.' });
  if (!call.metaOffer) return socket.emit('error', { message: 'No SDP offer from WhatsApp.' });

  // Multi-agent: only the first Accept may own the call.
  if (call.claimedBy && call.claimedBy !== socket.id) {
    const who = call.agentName || 'another agent';
    log('Accept rejected — already claimed by', call.claimedBy, callId);
    return socket.emit('error', { message: `Call already taken by ${who}.` });
  }
  if (call.claimedBy === socket.id && call.pcBrowser) {
    return; // duplicate accept while already connecting
  }

  call.claimedBy = socket.id;
  call.agentName = agentName || agents.get(socket.id)?.name || '';
  call.metaAccepted = false;
  if (call.ringTimer) {
    clearTimeout(call.ringTimer);
    call.ringTimer = null;
  }

  // Tell every other softphone to stop ringing THIS call immediately.
  // Other agents stay free to answer OTHER concurrent calls.
  socket.broadcast.emit('call_taken', {
    callId,
    agentSocketId: socket.id,
    agentName: call.agentName,
  });
  log('Agent claimed', callId, '→', call.agentName || socket.id,
    `(active calls now: ${[...calls.values()].filter((c) => c.claimedBy).length})`);

  log('Building media bridge for', callId);

  // Two "sources": audio we inject INTO each peer.
  const toBrowser = new RTCAudioSource(); // customer voice -> agent
  const toMeta = new RTCAudioSource();    // agent mic       -> customer
  const toBrowserTrack = toBrowser.createTrack();
  const toMetaTrack = toMeta.createTrack();

  // ---- Meta FIRST (pre_accept ASAP — Meta only keeps the call ~30–60s) ----
  const pcMeta = new RTCPeerConnection({ iceServers });
  addAudioTrack(pcMeta, toMetaTrack);
  pcMeta.ontrack = (e) => {
    log('Meta/customer track received for', callId, e.track?.kind, e.track?.readyState);
    call.sinkMeta = pipe(e.track, toBrowser, (samples, rate) => {
      appendRecSamples(call, 'customer', samples, rate);
    });
  };
  await pcMeta.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: call.metaOffer }));
  const metaAnswer = await pcMeta.createAnswer();
  await pcMeta.setLocalDescription(metaAnswer);
  await waitIceComplete(pcMeta);
  const answerSdp = forceActiveSetup(pcMeta.localDescription.sdp);

  // [callfix] pre_accept now, but send "accept" only after the agent's browser
  // audio has connected (below). Accepting first left the customer with a
  // running call timer whenever the agent's audio never connected.
  await metaCallAction(callId, 'pre_accept', answerSdp);
  call.preAccepted = true;
  call.pcMeta = pcMeta;

  // ---- Then agent browser (offer/answer) ----
  const pcBrowser = new RTCPeerConnection({ iceServers });
  addAudioTrack(pcBrowser, toBrowserTrack);
  pcBrowser.onicecandidate = (e) => {
    if (e.candidate) socket.emit('ice_candidate', { source: 'br', candidate: e.candidate });
  };
  pcBrowser.ontrack = (e) => {
    log('Browser mic track received for', callId, e.track?.kind, e.track?.readyState);
    call.sinkBrowser = pipe(e.track, toMeta, (samples, rate) => {
      appendRecSamples(call, 'agent', samples, rate);
    });
  };
  await pcBrowser.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: browserSdp }));
  const brAnswer = await pcBrowser.createAnswer();
  await pcBrowser.setLocalDescription(brAnswer);
  call.pcBrowser = pcBrowser;
  socket.emit('call_accepted', { callId, sdpAnswer: pcBrowser.localDescription.sdp });

  call.toBrowser = toBrowser;
  call.toMeta = toMeta;

  // [callfix] Wait for the agent's audio before accepting with Meta.
  const agentConnected = await waitPeerConnected(pcBrowser, AGENT_MEDIA_TIMEOUT_MS);
  if (calls.get(callId) !== call || call.claimedBy !== socket.id) return; // ended meanwhile
  if (!agentConnected) {
    log('Agent audio never connected — ending call', callId,
      'conn=', pcBrowser.connectionState, 'ice=', pcBrowser.iceConnectionState);
    socket.emit('error', {
      message: 'Call audio could not connect to this computer, so the call was ended. '
        + 'Check the network / TURN server.',
    });
    metaCallAction(callId, 'terminate').catch(() => {});
    endCall(callId, 'agent_media_failed');
    return;
  }
  await metaCallAction(callId, 'accept', answerSdp);
  call.metaAccepted = true;
  call.answeredAt = Date.now();
  log('Call', callId, 'connected with', call.agentName || socket.id);
}

// ── Outbound: agent starts a call from a contact (EXPERIMENTAL) ──────────
// NOTE: Meta requires an approved "call permission" from the user before a
// business-initiated call is allowed. The 24h messaging window is NOT enough.
// Permission is separate (temporary ~7 days after user accepts a request,
// or callback permission after they call you). Blocked in some countries.
function normalizeWaTo(to) {
  return String(to || '').replace(/\D/g, '');
}

async function checkCallPermission(userWaId) {
  if (!TOKEN || !PHONE_ID || !userWaId) return { ok: false, detail: 'missing config' };
  try {
    const url = `https://graph.facebook.com/${VER}/${PHONE_ID}/call_permissions?user_wa_id=${encodeURIComponent(userWaId)}`;
    const r = await fetch(url, { headers: { Authorization: `Bearer ${TOKEN}` } });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) {
      log('call_permissions check FAILED:', JSON.stringify(j));
      // Don't block — Meta may still allow; we'll surface connect errors.
      return { ok: true, detail: j, skipped: true };
    }
    const perms = j?.permission || j?.data || j;
    log('call_permissions:', JSON.stringify(j));
    const status = j?.permission?.status || j?.status
      || (Array.isArray(j?.data) ? j.data[0]?.status : undefined);
    if (status && /^(temporary|permanent|granted|allowed)$/i.test(status)) {
      return { ok: true, detail: j };
    }
    if (status && /no_permission|denied|revoked|not_granted/i.test(status)) {
      return { ok: false, detail: j, status };
    }
    return { ok: true, detail: j, unknown: true };
  } catch (e) {
    log('call_permissions error:', e.message);
    return { ok: true, skipped: true };
  }
}

async function handleOutbound(socket, { to, browserSdp }) {
  const phone = normalizeWaTo(to);
  log('Outbound call requested to', to, '→ normalized', phone);
  if (!phone) {
    return socket.emit('error', { message: 'Missing / invalid phone number for WhatsApp call.' });
  }

  const perm = await checkCallPermission(phone);
  if (perm.ok === false) {
    const msg = 'Customer has not granted WhatsApp call permission. '
      + 'Send a call-permission request in chat first (24h messaging window ≠ call permission).';
    log('Outbound blocked — no call permission', phone, JSON.stringify(perm.detail || {}));
    return socket.emit('error', { message: msg });
  }

  const toBrowser = new RTCAudioSource();
  const toMeta = new RTCAudioSource();

  const pcBrowser = new RTCPeerConnection({ iceServers });
  addAudioTrack(pcBrowser, toBrowser.createTrack());
  pcBrowser.onicecandidate = (e) => {
    if (e.candidate) socket.emit('ice_candidate', { source: 'br', candidate: e.candidate });
  };
  // callId is unknown until Meta responds — bind recorder after calls.set
  const recHolder = { call: null };
  let sinkBrowser;
  pcBrowser.ontrack = (e) => {
    sinkBrowser = pipe(e.track, toMeta, (samples, rate) => {
      if (recHolder.call) appendRecSamples(recHolder.call, 'agent', samples, rate);
    });
  };
  await pcBrowser.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: browserSdp }));
  const brAnswer = await pcBrowser.createAnswer();
  await pcBrowser.setLocalDescription(brAnswer);
  socket.emit('outbound_prepared', { sdpAnswer: pcBrowser.localDescription.sdp });

  // Meta-facing peer: WE are the offerer for an outbound call.
  const pcMeta = new RTCPeerConnection({ iceServers });
  addAudioTrack(pcMeta, toMeta.createTrack());
  let sinkMeta;
  pcMeta.ontrack = (e) => {
    sinkMeta = pipe(e.track, toBrowser, (samples, rate) => {
      if (recHolder.call) appendRecSamples(recHolder.call, 'customer', samples, rate);
    });
  };
  const offer = await pcMeta.createOffer({ offerToReceiveAudio: true });
  await pcMeta.setLocalDescription(offer);
  await waitIceComplete(pcMeta);

  const r = await fetch(`https://graph.facebook.com/${VER}/${PHONE_ID}/calls`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      messaging_product: 'whatsapp',
      to: phone,
      action: 'connect',
      session: { sdp_type: 'offer', sdp: pcMeta.localDescription.sdp },
    }),
  });
  const j = await r.json().catch(() => ({}));
  const callId = j?.calls?.[0]?.id || j?.call_id;
  if (!r.ok || !callId) {
    log('Outbound connect FAILED:', r.status, JSON.stringify(j));
    try { pcBrowser.close(); pcMeta.close(); } catch {}
    const detail = j?.error?.message || j?.error?.error_user_msg || JSON.stringify(j);
    let hint = '';
    if (r.status === 401 || /oauth|access token|190/i.test(detail)) {
      hint = ' Render WHATSAPP_TOKEN is invalid/expired — paste the same Access Token from Odoo → WhatsApp Meta Config.';
    } else if (/permission|138006/i.test(detail)) {
      hint = ' Ask the customer to accept a WhatsApp call permission request first.';
    }
    return socket.emit('error', {
      message: `Could not place call (HTTP ${r.status}): ${detail}.${hint}`,
    });
  }

  const callRow = {
    metaCallId: callId, from: phone, direction: 'outbound', phoneId: PHONE_ID,
    pcBrowser, pcMeta, toBrowser, toMeta, sinkBrowser, sinkMeta,
    createdAt: Date.now(), answeredAt: Date.now(), claimedBy: socket.id,
  };
  recHolder.call = callRow;
  calls.set(callId, callRow);
  socket.emit('outbound_ringing', { callId });
  log('Outbound call', callId, 'ringing on', phone);
}

// ── End / clean up a call and log it back to Odoo ───────────────────────
function endCall(callId, reason) {
  markCallEnded(callId);
  const call = calls.get(callId);
  if (!call) {
    // Still silence every softphone — customer may hang up after we already
    // cleaned locally, or Meta terminate arrives twice.
    io.emit('stop_ringing', { callId, reason: reason || 'ended' });
    io.emit('call_ended', { callId, reason: reason || 'ended', duration: 0 });
    return;
  }
  const duration = call.answeredAt ? Math.round((Date.now() - call.answeredAt) / 1000) : 0;
  const recSnapshot = call.rec
    ? {
        customer: (call.rec.customer || []).slice(),
        agent: (call.rec.agent || []).slice(),
        sampleRate: call.rec.sampleRate || 48000,
        samples: call.rec.samples || 0,
      }
    : null;

  if (call.ringTimer) {
    clearTimeout(call.ringTimer);
    call.ringTimer = null;
  }
  try { call.sinkMeta?.stop?.(); } catch {}
  try { call.sinkBrowser?.stop?.(); } catch {}
  try { call.pcBrowser?.close(); } catch {}
  try { call.pcMeta?.close(); } catch {}
  calls.delete(callId);

  // stop_ringing first so multi-browser desks silence even if call_ended is missed
  io.emit('stop_ringing', { callId, reason });
  io.emit('call_ended', { callId, reason, duration });
  log(
    'Call', callId, 'ended:', reason,
    `(${duration}s) recSamples=${recSnapshot?.samples || 0}`,
  );

  // Sequential: create/update call row first, then attach WAV
  (async () => {
    // phone_number_id: which of our business numbers the call was on, so
    // Odoo files it under the customer's chat for that number.
    await logCallToOdoo({
      call_id: callId,
      caller_phone: call.from,
      status: reason,
      duration,
      direction: call.direction,
      phone_number_id: call.phoneId || PHONE_ID,
    });
    await uploadRecordingToOdoo({
      callId,
      callerPhone: call.from,
      direction: call.direction,
      duration,
      rec: recSnapshot,
      phoneNumberId: call.phoneId || PHONE_ID,
    });
  })().catch((e) => log('post-call Odoo sync error:', e.message || e));
}

// Odoo routes are type='jsonrpc' => they need the JSON-RPC 2.0 envelope.
async function logCallToOdoo(params) {
  if (!ODOO_URL) {
    log('Odoo call_ended SKIPPED: ODOO_URL not set');
    return;
  }
  try {
    const r = await fetch(`${ODOO_URL}/whatsapp/call_ended`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Bridge-Secret': SECRET,
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        method: 'call',
        id: Date.now(),
        params: { ...params, secret: SECRET },
      }),
    });
    const j = await r.json().catch(() => ({}));
    if (!r.ok || j?.error || j?.result?.error) {
      log('Odoo call_ended REJECTED:', r.status, JSON.stringify(j));
    } else {
      log('Odoo call_ended OK:', JSON.stringify(j?.result || j));
    }
  } catch (e) {
    log('Odoo call_ended callback failed:', e.message);
  }
}

async function uploadRecordingToOdoo({ callId, callerPhone, direction, duration, rec, phoneNumberId }) {
  if (!ODOO_URL) {
    log('Odoo call_recording SKIPPED: ODOO_URL not set');
    return;
  }
  if (!rec || !rec.samples) {
    log('Odoo call_recording SKIPPED: no audio captured (samples=0) call=', callId);
    return;
  }
  const customer = concatInt16(rec.customer || []);
  const agent = concatInt16(rec.agent || []);
  const mixed = customer.length || agent.length
    ? mixMonoPcm(customer, agent)
    : new Int16Array(0);
  if (!mixed.length) {
    log('Odoo call_recording SKIPPED: empty mix call=', callId,
      `customer=${customer.length} agent=${agent.length}`);
    return;
  }
  const sampleRate = rec.sampleRate || 48000;
  const audio_b64 = pcmToWavBase64(mixed, sampleRate);
  log(
    'Odoo call_recording uploading', callId,
    `bytes≈${Math.round(audio_b64.length * 0.75)}`,
    `customer=${customer.length} agent=${agent.length}`,
  );
  try {
    const r = await fetch(`${ODOO_URL}/whatsapp/call_recording`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Bridge-Secret': SECRET,
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        method: 'call',
        id: Date.now(),
        params: {
          call_id: callId,
          audio_b64,
          filename: `call_${callId}.wav`,
          mimetype: 'audio/wav',
          duration: duration || Math.round(mixed.length / sampleRate),
          caller_phone: callerPhone,
          direction,
          phone_number_id: phoneNumberId,
          secret: SECRET,
        },
      }),
    });
    const j = await r.json().catch(() => ({}));
    if (!r.ok || j?.error || j?.result?.error) {
      log('Odoo call_recording REJECTED:', r.status, JSON.stringify(j));
    } else {
      log('Odoo call_recording OK:', JSON.stringify(j?.result || j));
    }
  } catch (e) {
    log('Odoo call_recording callback failed:', e.message);
  }
}

// ── Socket.IO wiring (the agent browser) ────────────────────────────────
io.on('connection', (socket) => {
  log('Agent connected:', socket.id, `(${agents.size + 1} online)`);

  socket.on('agent_hello', ({
    name, clientId, visible = true, focused = false,
  } = {}) => {
    const now = Date.now();
    const previous = agents.get(socket.id);
    const isNewSocket = !previous;
    agents.set(socket.id, {
      name: name || previous?.name || '',
      clientId: clientId || previous?.clientId || socket.id,
      visible: Boolean(visible),
      focused: Boolean(focused),
      connectedAt: previous?.connectedAt || now,
      updatedAt: now,
    });
    if (isNewSocket) {
      log('Agent hello (new):', socket.id, name || '(unnamed)');
    }
    // ONLY replay ringing state for brand-new socket connections (page load /
    // reconnect). Presence focus/blur used to re-emit incoming_call on EVERY
    // hello — that kept all browsers ringing after the customer hung up.
    if (!isNewSocket) return;
    for (const call of calls.values()) {
      if (call.claimedBy || call.direction !== 'inbound') continue;
      if (wasRecentlyEnded(call.metaCallId)) continue;
      emitIncomingCall(call);
    }
  });

  socket.on('accept_call', (d) =>
    handleAccept(socket, d).catch((e) => {
      log('accept_call error:', e.message);
      socket.emit('error', { message: e.message });
      const call = d?.callId && calls.get(d.callId);
      if (!call || call.claimedBy !== socket.id) return;

      // Meta already dropped this call (classic: "acid… not found or already ended").
      // Do NOT re-ring Odoo with a dead callId — that is the "WhatsApp failed /
      // Odoo keeps ringing" bug.
      if (isDeadCallError(e.message) || call.metaAccepted || call.answeredAt) {
        log('Accept failed — ending dead/partial call', d.callId);
        metaCallAction(d.callId, 'terminate').catch(() => {});
        endCall(d.callId, 'failed');
        return;
      }

      // Setup glitch before Meta knew about us — still end cleanly (like last
      // working build). Ghost re-rings with the same acid id confuse agents.
      log('Accept failed before Meta accept — ending call (no ghost re-ring)', d.callId);
      metaCallAction(d.callId, 'terminate').catch(() => {});
      endCall(d.callId, 'failed');
    })
  );

  // One agent declines — do NOT hang up Meta; others may still answer.
  socket.on('decline_call', ({ callId } = {}) => {
    const call = calls.get(callId);
    if (!call || call.claimedBy) return;
    if (!call.declinedBy) call.declinedBy = new Set();
    call.declinedBy.add(socket.id);
    log('Agent declined (still ringing others):', socket.id, callId);
    const ringingSockets = ringingAgentSockets();
    if (ringingSockets.length && ringingSockets.every((s) => call.declinedBy.has(s.id))) {
      metaCallAction(callId, 'terminate').catch(() => {});
      endCall(callId, 'rejected');
    }
  });

  // Legacy alias — treat like decline so old clients don't kill the queue.
  socket.on('reject_call', ({ callId } = {}) => {
    const call = calls.get(callId);
    if (!call || call.claimedBy) return;
    if (!call.declinedBy) call.declinedBy = new Set();
    call.declinedBy.add(socket.id);
    log('Agent reject_call → decline only:', socket.id, callId);
  });

  socket.on('end_call', ({ callId } = {}) => {
    const call = calls.get(callId);
    if (!call) return;
    // Only the claiming agent (or anyone if unclaimed edge case) may hang up.
    if (call.claimedBy && call.claimedBy !== socket.id) {
      return socket.emit('error', { message: 'Only the agent on the call can hang up.' });
    }
    metaCallAction(callId, 'terminate').catch(() => {});
    endCall(callId, 'agent_ended');
  });

  socket.on('ice_candidate', ({ callId, candidate } = {}) => {
    const call = calls.get(callId);
    if (!call?.pcBrowser || !candidate) return;
    if (call.claimedBy && call.claimedBy !== socket.id) return;
    call.pcBrowser.addIceCandidate(new RTCIceCandidate(candidate)).catch(() => {});
  });

  socket.on('start_outbound_call', (d) =>
    handleOutbound(socket, d).catch((e) => {
      log('start_outbound_call error:', e.message);
      socket.emit('error', { message: e.message });
    })
  );

  socket.on('disconnect', () => {
    agents.delete(socket.id);
    log('Agent disconnected:', socket.id, `(${agents.size} online)`);
    for (const [callId, call] of calls.entries()) {
      if (call.claimedBy !== socket.id) continue;
      // [callfix] A pre-accepted call cannot be offered again: end it cleanly.
      if (call.answeredAt || call.metaAccepted || call.preAccepted) {
        metaCallAction(callId, 'terminate').catch(() => {});
        endCall(callId, 'agent_disconnected');
      } else {
        // Dropped during setup — free the call for other agents
        log('Claimer disconnected before Meta accept — releasing', callId);
        try { call.pcBrowser?.close(); } catch {}
        try { call.pcMeta?.close(); } catch {}
        call.pcBrowser = null;
        call.pcMeta = null;
        call.claimedBy = null;
        call.agentName = '';
        emitIncomingCall(call);
      }
    }
  });
});

// ── Boot ────────────────────────────────────────────────────────────────
validateEnv();
// Soft check: prove the Meta token still works (401 here = outbound will fail).
(async () => {
  try {
    const r = await fetch(`https://graph.facebook.com/${VER}/${PHONE_ID}?fields=display_phone_number,is_official_business_account`, {
      headers: { Authorization: `Bearer ${TOKEN}` },
    });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) {
      log('WARNING: Meta token check FAILED', r.status, JSON.stringify(j));
      log('         Update WHATSAPP_TOKEN on Render to match Odoo WhatsApp Meta access token.');
    } else {
      log('Meta token OK — number', j.display_phone_number || PHONE_ID);
    }
  } catch (e) {
    log('WARNING: Meta token check error:', e.message);
  }
})();
server.listen(PORT, () => {
  log(`WhatsApp call bridge listening on :${PORT}`);
  log(`  Odoo URL       : ${ODOO_URL || '(not set!)'}`);
  log(`  Phone Number ID: ${PHONE_ID || '(not set!)'}`);
  log(`  Graph version  : ${VER}`);
  log(`  TURN           : ${process.env.TURN_URL ? 'configured' : 'STUN only (add TURN for production)'}`);
  log(`  Ring timeout   : ${RING_TIMEOUT_MS}ms (multi-agent queue)`);
});
