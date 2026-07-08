// Optional: run the bridge under pm2 so it restarts on crash / reboot.
// (Only needed if you self-host on a plain VPS. On Render you do NOT need this.)
//   npm install -g pm2
//   pm2 start ecosystem.config.js
//   pm2 save && pm2 startup
module.exports = {
  apps: [
    {
      name: 'whatsapp-call-bridge',
      script: 'bridge.js',
      instances: 1,
      autorestart: true,
      max_restarts: 20,
      env: { NODE_ENV: 'production' },
    },
  ],
};
