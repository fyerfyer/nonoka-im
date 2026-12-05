FROM node:22-alpine AS deps
WORKDIR /app
RUN corepack enable
# Overridable for networks with slow access to the default npm registry.
ARG NPM_REGISTRY=https://registry.npmmirror.com
ENV npm_config_registry=${NPM_REGISTRY}
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

FROM node:22-alpine AS builder
WORKDIR /app
RUN corepack enable
COPY --from=deps /app/node_modules ./node_modules
COPY . .
# NEXT_PUBLIC_* vars are baked into the client bundle at build time.
ARG NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000
ARG NEXT_PUBLIC_TRACE_URL_TEMPLATE=http://127.0.0.1:16686/trace/{traceId}
# Comma-separated HTTP/WS gateway origins for CSP connect-src (multi-gateway).
ARG NEXT_PUBLIC_GATEWAY_ORIGINS=
ENV NEXT_PUBLIC_API_BASE_URL=${NEXT_PUBLIC_API_BASE_URL}
ENV NEXT_PUBLIC_TRACE_URL_TEMPLATE=${NEXT_PUBLIC_TRACE_URL_TEMPLATE}
ENV NEXT_PUBLIC_GATEWAY_ORIGINS=${NEXT_PUBLIC_GATEWAY_ORIGINS}
RUN pnpm build

FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder /app/.next/standalone ./
COPY --from=builder /app/.next/static ./.next/static
COPY --from=builder /app/public ./public
EXPOSE 3000
CMD ["node", "server.js"]
