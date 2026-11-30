FROM node:24.21.0-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts
COPY LICENSE ./
COPY broker/catalog.ts broker/server.ts broker/metrics.ts broker/tool-map.ts ./broker/
USER node
EXPOSE 8080
CMD ["node", "broker/server.ts"]
