# WhatsApp Call Bridge — production image
#
# Node 20 on Debian bookworm (glibc). @roamhq/wrtc ships prebuilt
# linux-x64 binaries that need glibc, so we use the full (non-alpine)
# base image to avoid musl incompatibilities.
FROM node:20-bookworm-slim

WORKDIR /app

# Install dependencies first so Docker can cache this layer.
# No package-lock is committed, so use `npm install`.
COPY package.json ./
RUN npm install --omit=dev

# App source
COPY . .

# Render injects $PORT; the bridge reads it. Documented default is 3001.
ENV NODE_ENV=production
EXPOSE 3001

CMD ["node", "bridge.js"]
