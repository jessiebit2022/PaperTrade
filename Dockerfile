FROM node:22-alpine AS base
WORKDIR /app
COPY package*.json ./
RUN npm ci --no-audit
COPY . .
FROM base AS api
CMD ["npm","run","api"]
FROM base AS web
ENV NEXT_TELEMETRY_DISABLED=1
RUN npm run build
CMD ["npm","start"]
