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
 *     emit  -> call_accepted {callId, sdpAnswer}
 *     emit  -> outbound_prepared {sdpAnswer}
 *     emit  -> outbound_ringing {callId}
 *     emit  -> call_ended {reason, duration}
 *     emit  -> ice_candidate {source:'br', candidate}
 *     emit  -> error {message}
 *     recv  <- accept_call {callId, browserSdp}
 *     recv  <- reject_call {callId}
 *     recv  <- end_call {callId}
 *     recv  <- ice_candidate {callId, candidate}
 *     recv  <- start_outbound_call {to, browserSdp}
 *
 *   HTTP  (called back INTO Odoo, JSON-RPC 2.0):
 *     POST {ODOO_URL}/whatsapp/call_ended   (logs the call in wa.meta.call)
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
const calls = new Map(); // callId -> { pcMeta, pcBrowser, sinks, from, direction, answeredAt, metaOffer, callerName }

// ── Tiny logger ─────────────────────────────────────────────────────────
function log(...a) {
  console.log(new Date().toISOString(), '|', ...a);
}

// ── Express + Socket.IO ─────────────────────────────────────────────────
const app = express();
app.use(express.json({ limit: '2mb' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  // socket.io serves its browser client at /socket.io/socket.io.js by default,
  // which is what softphone.js loads.
});

// ── Health (Odoo "Test Bridge" button hits this) ────────────────────────
app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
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
        for (const c of value.calls || []) {
          handleMetaCallEvent(c, callerName);
        }
      }
    }
  } catch (e) {
    log('webhook/calls parse error:', e.message);
  }
  // Always 200 quickly so Meta/Odoo don't retry.
  res.status(200).send('OK');
});

function handleMetaCallEvent(c, callerName) {
  const event = c.event;
  const callId = c.id;

  if (event === 'connect') {
    // Inbound: a WhatsApp user is calling the business number.
    // c.session.sdp is Meta's SDP OFFER; c.session.sdp_type === 'offer'
    calls.set(callId, {
      metaCallId: callId,
      from: c.from,
      to: c.to,
      direction: 'inbound',
      callerName,
      metaOffer: c.session?.sdp,
      createdAt: Date.now(),
      answeredAt: null,
    });
    log('INCOMING call', callId, 'from', c.from, `(${callerName || 'unknown'})`);
    io.emit('incoming_call', { callId, callerPhone: c.from, callerName });
    return;
  }

  if (event === 'terminate') {
    log('Meta TERMINATED call', callId);
    endCall(callId, 'WA peer disconnected');
    return;
  }

  // Outbound answer: the callee accepted and Meta returns their SDP answer.
  const call = calls.get(callId);
  if (call && call.direction === 'outbound' && c.session?.sdp && call.pcMeta) {
    log('Outbound call answered by', call.from);
    call.pcMeta
      .setRemoteDescription(new RTCSessionDescription({ type: 'answer', sdp: c.session.sdp }))
      .catch((e) => log('outbound setRemote failed:', e.message));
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

// Wire raw PCM audio from one peer's incoming track into the other peer.
function pipe(track, destSource) {
  const sink = new RTCAudioSink(track);
  sink.ondata = (data) => {
    try { destSource.onData(data); } catch {}
  };
  return sink;
}

// ── Call Meta Graph API to control the call (pre_accept / accept / terminate)
async function metaCallAction(callId, action, sdpAnswer) {
  if (!TOKEN || !PHONE_ID) throw new Error('WHATSAPP_TOKEN / PHONE_NUMBER_ID not set');
  const body = { messaging_product: 'whatsapp', call_id: callId, action };
  if (sdpAnswer) body.session = { sdp_type: 'answer', sdp: sdpAnswer };

  const r = await fetch(`https://graph.facebook.com/${VER}/${PHONE_ID}/calls`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) {
    log(`Meta ${action} FAILED (${r.status}):`, JSON.stringify(j));
    throw new Error(`meta ${action} failed`);
  }
  log(`Meta ${action} OK`);
  return j;
}

// ── Inbound: agent clicked Accept ───────────────────────────────────────
async function handleAccept(socket, { callId, browserSdp }) {
  const call = calls.get(callId);
  if (!call) return socket.emit('error', { message: 'Unknown or expired call.' });
  if (!call.metaOffer) return socket.emit('error', { message: 'No SDP offer from WhatsApp.' });

  log('Agent accepted', callId, '- building media bridge');

  // Two "sources": audio we inject INTO each peer.
  const toBrowser = new RTCAudioSource(); // customer voice -> agent
  const toMeta = new RTCAudioSource();    // agent mic       -> customer
  const toBrowserTrack = toBrowser.createTrack();
  const toMetaTrack = toMeta.createTrack();

  // ---- Peer facing the AGENT BROWSER (browser sent an OFFER; we answer) ----
  const pcBrowser = new RTCPeerConnection({ iceServers });
  pcBrowser.addTrack(toBrowserTrack);
  pcBrowser.onicecandidate = (e) => {
    if (e.candidate) socket.emit('ice_candidate', { source: 'br', candidate: e.candidate });
  };
  pcBrowser.ontrack = (e) => {
    call.sinkBrowser = pipe(e.track, toMeta); // agent mic -> Meta
  };
  await pcBrowser.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: browserSdp }));
  const brAnswer = await pcBrowser.createAnswer();
  await pcBrowser.setLocalDescription(brAnswer);
  socket.emit('call_accepted', { callId, sdpAnswer: pcBrowser.localDescription.sdp });

  // ---- Peer facing META (Meta sent an OFFER; we answer) ----
  const pcMeta = new RTCPeerConnection({ iceServers });
  pcMeta.addTrack(toMetaTrack);
  pcMeta.ontrack = (e) => {
    call.sinkMeta = pipe(e.track, toBrowser); // customer voice -> browser
  };
  await pcMeta.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: call.metaOffer }));
  const metaAnswer = await pcMeta.createAnswer();
  await pcMeta.setLocalDescription(metaAnswer);
  await waitIceComplete(pcMeta);
  const answerSdp = forceActiveSetup(pcMeta.localDescription.sdp);

  // Tell Meta we're taking the call. pre_accept MUST come before accept.
  await metaCallAction(callId, 'pre_accept', answerSdp);
  await metaCallAction(callId, 'accept', answerSdp);

  call.pcBrowser = pcBrowser;
  call.pcMeta = pcMeta;
  call.toBrowser = toBrowser;
  call.toMeta = toMeta;
  call.answeredAt = Date.now();
  log('Call', callId, 'connected');
}

// ── Outbound: agent starts a call from a contact (EXPERIMENTAL) ──────────
// NOTE: Meta requires an approved "call permission" from the user before a
// business-initiated call is allowed, and business-initiated calling is
// blocked in some countries. Inbound is the primary, tested path.
async function handleOutbound(socket, { to, browserSdp }) {
  log('Outbound call requested to', to);

  const toBrowser = new RTCAudioSource();
  const toMeta = new RTCAudioSource();

  const pcBrowser = new RTCPeerConnection({ iceServers });
  pcBrowser.addTrack(toBrowser.createTrack());
  pcBrowser.onicecandidate = (e) => {
    if (e.candidate) socket.emit('ice_candidate', { source: 'br', candidate: e.candidate });
  };
  let sinkBrowser;
  pcBrowser.ontrack = (e) => { sinkBrowser = pipe(e.track, toMeta); };
  await pcBrowser.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: browserSdp }));
  const brAnswer = await pcBrowser.createAnswer();
  await pcBrowser.setLocalDescription(brAnswer);
  socket.emit('outbound_prepared', { sdpAnswer: pcBrowser.localDescription.sdp });

  // Meta-facing peer: WE are the offerer for an outbound call.
  const pcMeta = new RTCPeerConnection({ iceServers });
  pcMeta.addTrack(toMeta.createTrack());
  let sinkMeta;
  pcMeta.ontrack = (e) => { sinkMeta = pipe(e.track, toBrowser); };
  const offer = await pcMeta.createOffer({ offerToReceiveAudio: true });
  await pcMeta.setLocalDescription(offer);
  await waitIceComplete(pcMeta);

  const r = await fetch(`https://graph.facebook.com/${VER}/${PHONE_ID}/calls`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      messaging_product: 'whatsapp',
      to,
      action: 'connect',
      session: { sdp_type: 'offer', sdp: pcMeta.localDescription.sdp },
    }),
  });
  const j = await r.json().catch(() => ({}));
  const callId = j?.calls?.[0]?.id || j?.call_id;
  if (!r.ok || !callId) {
    log('Outbound connect FAILED:', JSON.stringify(j));
    try { pcBrowser.close(); pcMeta.close(); } catch {}
    return socket.emit('error', { message: 'Could not start WhatsApp call (see bridge logs).' });
  }

  calls.set(callId, {
    metaCallId: callId, from: to, direction: 'outbound',
    pcBrowser, pcMeta, toBrowser, toMeta, sinkBrowser, sinkMeta,
    createdAt: Date.now(), answeredAt: Date.now(),
  });
  socket.emit('outbound_ringing', { callId });
  log('Outbound call', callId, 'ringing');
}

// ── End / clean up a call and log it back to Odoo ───────────────────────
function endCall(callId, reason) {
  const call = calls.get(callId);
  if (!call) return;
  const duration = call.answeredAt ? Math.round((Date.now() - call.answeredAt) / 1000) : 0;

  try { call.sinkMeta?.stop?.(); } catch {}
  try { call.sinkBrowser?.stop?.(); } catch {}
  try { call.pcBrowser?.close(); } catch {}
  try { call.pcMeta?.close(); } catch {}
  calls.delete(callId);

  io.emit('call_ended', { reason, duration });
  logCallToOdoo({
    call_id: callId,
    caller_phone: call.from,
    status: reason,
    duration,
    direction: call.direction,
  });
  log('Call', callId, 'ended:', reason, `(${duration}s)`);
}

// Odoo routes are type='json' => they need the JSON-RPC 2.0 envelope.
async function logCallToOdoo(params) {
  if (!ODOO_URL) return;
  try {
    await fetch(`${ODOO_URL}/whatsapp/call_ended`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        method: 'call',
        params: { ...params, secret: SECRET },
      }),
    });
  } catch (e) {
    log('Odoo call_ended callback failed:', e.message);
  }
}

// ── Socket.IO wiring (the agent browser) ────────────────────────────────
io.on('connection', (socket) => {
  log('Agent connected:', socket.id);

  socket.on('accept_call', (d) =>
    handleAccept(socket, d).catch((e) => {
      log('accept_call error:', e.message);
      socket.emit('error', { message: e.message });
      if (d?.callId) endCall(d.callId, 'failed');
    })
  );

  socket.on('reject_call', ({ callId }) => {
    metaCallAction(callId, 'terminate').catch(() => {});
    endCall(callId, 'rejected');
  });

  socket.on('end_call', ({ callId }) => {
    metaCallAction(callId, 'terminate').catch(() => {});
    endCall(callId, 'agent_ended');
  });

  socket.on('ice_candidate', ({ callId, candidate }) => {
    const call = calls.get(callId);
    if (call?.pcBrowser && candidate) {
      call.pcBrowser.addIceCandidate(new RTCIceCandidate(candidate)).catch(() => {});
    }
  });

  socket.on('start_outbound_call', (d) =>
    handleOutbound(socket, d).catch((e) => {
      log('start_outbound_call error:', e.message);
      socket.emit('error', { message: e.message });
    })
  );

  socket.on('disconnect', () => log('Agent disconnected:', socket.id));
});

// ── Boot ────────────────────────────────────────────────────────────────
validateEnv();
server.listen(PORT, () => {
  log(`WhatsApp call bridge listening on :${PORT}`);
  log(`  Odoo URL       : ${ODOO_URL || '(not set!)'}`);
  log(`  Phone Number ID: ${PHONE_ID || '(not set!)'}`);
  log(`  Graph version  : ${VER}`);
  log(`  TURN           : ${process.env.TURN_URL ? 'configured' : 'STUN only (add TURN for production)'}`);
});
