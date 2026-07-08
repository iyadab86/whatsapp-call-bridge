# WhatsApp Call Bridge (for the Odoo softphone)

This is the missing third piece that connects the **WhatsApp Business Calling API**
to your two Odoo modules (`whatsapp_meta` + `whatsapp_softphone`). It answers the
call on WhatsApp's side and relays the audio to the softphone in your browser.

```
WhatsApp user  ──►  Meta  ──webhook──►  Odoo  ──forwards──►  THIS BRIDGE  ──audio──►  Agent browser
```

You do **not** need to change any code in the two Odoo modules. This runs as a
separate small server. It must be reachable over **HTTPS** (the browser loads the
Socket.IO client from this bridge, and an `https://` Odoo will block a plain
`http://` bridge as mixed content). Render gives you HTTPS automatically.

---

## Deploy on Render (recommended, HTTPS included) — for a non-technical operator

You need two free accounts: **GitHub** (to hold the code) and **Render**
(to run it). Have the 5 values from the section *"The 5 values you must paste"*
below ready before you start.

### A. Put the code on GitHub
1. Create a new **empty** repository on GitHub (e.g. `whatsapp-call-bridge`).
2. Upload the contents of this `whatsapp_call_bridge/` folder to it
   (drag-and-drop on github.com works, or `git push`). Make sure the files
   `bridge.js`, `Dockerfile`, and `render.yaml` are at the **top level** of the repo.

### B. Create the service on Render
1. Go to <https://dashboard.render.com> and log in.
2. Click **New +** → **Blueprint**.
3. Choose **Connect a repository** and pick the repo from step A
   (authorize Render to access GitHub if it asks).
4. Render reads `render.yaml` and shows a service named **whatsapp-call-bridge**.
   Click **Apply**.
5. Render now asks you to fill in the environment values. Paste the 5 values
   (see below), then click **Create / Apply** again.
6. Wait for the build to finish and the status to turn **Live** (green).
7. At the top of the service page, copy the public URL. It looks like
   `https://whatsapp-call-bridge-xxxx.onrender.com`. **This is your Bridge URL.**

### C. Confirm it works
Open `https://<your-bridge-url>/health` in a browser. You should see something like
`{"status":"ok","activeCalls":0,"uptime":12}`. If you see that over **https**, the
bridge is deployed correctly.

### The 5 values you must paste (and where to get them)
| Render field | What to paste | Where to get it |
|---|---|---|
| `BRIDGE_SECRET` | Any long random string you invent (e.g. 30+ characters). | You make it up. Keep a copy — you paste the SAME value into Odoo. |
| `ODOO_URL` | Your Odoo base address, no trailing slash, e.g. `https://odoo.yourcompany.com` | Your Odoo login URL. |
| `WHATSAPP_TOKEN` | Your permanent WhatsApp access token (starts with `EAAG…`). | Meta → your App → WhatsApp → API Setup / System User token. Same token your `whatsapp_meta` module already uses. |
| `WHATSAPP_PHONE_NUMBER_ID` | The Phone **Number ID** (a long number), **not** the phone number itself. | Meta → WhatsApp → API Setup → "Phone number ID". Same one in `whatsapp_meta`. |
| `GRAPH_API_VERSION` | The Graph API version, e.g. `v21.0`. | Match what your `whatsapp_meta` config uses. Already pre-filled to `v21.0`. |

---

## What you must still do MANUALLY (outside this code)

**(a) In Odoo → WhatsApp → Softphone Settings**
- Set **Bridge Server URL** to the Render HTTPS URL from step B.7
  (e.g. `https://whatsapp-call-bridge-xxxx.onrender.com`).
- Set **Bridge Secret** to the **exact same** string you used for `BRIDGE_SECRET` on Render.
- Click **Test Bridge** — it should say the bridge is online.

**(b) In Meta (developers.facebook.com → your App → WhatsApp → Configuration)**
- Subscribe the webhook to the **`calls`** field (not just `messages`).
- **Enable calling** on your phone number (WhatsApp Manager → Phone Numbers →
  gear → Calls). Calling is OFF by default.

**(c) Test**
- Place a real WhatsApp call **to your business number** from a normal phone.
  The softphone in Odoo should ring — accept it and talk.

---

## Run it locally (optional, for developers)

```bash
cd whatsapp_call_bridge
npm install
cp .env.example .env      # then edit .env and fill in every value
npm start
```

You should see `WhatsApp call bridge listening on :3001`. If a required value is
missing the bridge prints `FATAL: missing required environment variable(s): …`
and exits — fill it in and start again.

To keep it running on a plain VPS (restart on crash/reboot) use pm2:

```bash
npm install -g pm2
pm2 start ecosystem.config.js
pm2 save && pm2 startup
```

Note: on a plain VPS you must add HTTPS yourself (nginx/Caddy + a TLS cert).
Render does this for you.

---

## Important notes / gotchas

- **HTTPS is required in production.** The browser loads the Socket.IO client
  *from the bridge*, so an `https://` Odoo needs an `https://` bridge. Render
  provides this automatically.

- **Do not use Render's "free" plan for this.** Free web services sleep after
  inactivity, so the first incoming call would fail while it wakes up. Use
  `starter` (the Blueprint already sets this).

- **TURN server.** With only STUN (the default), audio can fail on strict NATs.
  For production, add the `TURN_*` values (uncomment them in `render.yaml` /
  paste them in Render).

- **This is the hard part of the setup.** The known WebRTC gotchas are already
  handled: `pre_accept` is sent before `accept`, the DTLS role is forced to
  `active`, and ICE is fully gathered before the answer is sent to Meta. If a
  call doesn't connect, read the bridge logs around the failed call
  (Render → your service → **Logs**) — every step is logged.

- **Inbound (receiving) is the primary, tested path.** Outbound
  (business-initiated) calling is included but secondary: Meta requires an
  approved call-permission from the user first, and it's blocked in some countries.

- **Recording** is not implemented in this version. Your Odoo module already has a
  `/whatsapp/call_recording` endpoint ready, so it can be added later.
