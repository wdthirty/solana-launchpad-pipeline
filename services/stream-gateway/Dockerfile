# Build stage
# Force rebuild: 2025-11-28-v2
FROM node:20-alpine AS builder

WORKDIR /app

# Install python for native modules (bufferutil, utf-8-validate)
RUN apk add --no-cache python3 make g++

# Copy all workspace files first (needed for proper resolution)
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json turbo.json ./
COPY packages/shared ./packages/shared
COPY services/stream-gateway ./services/stream-gateway

# Install pnpm
RUN npm install -g pnpm

# Install dependencies
RUN pnpm install --frozen-lockfile

# Build shared first
WORKDIR /app/packages/shared
RUN pnpm exec tsc
RUN ls -la dist/
WORKDIR /app

# Build stream-gateway
RUN pnpm --filter @solana-launchpad-pipeline/stream-gateway build

# Production stage
FROM node:20-alpine AS runner

WORKDIR /app

# Install pnpm for workspace support
RUN npm install -g pnpm

# Copy built files
COPY --from=builder /app/package.json ./
COPY --from=builder /app/pnpm-lock.yaml ./
COPY --from=builder /app/pnpm-workspace.yaml ./
COPY --from=builder /app/packages/shared/package.json ./packages/shared/
COPY --from=builder /app/packages/shared/dist ./packages/shared/dist
COPY --from=builder /app/services/stream-gateway/package.json ./services/stream-gateway/
COPY --from=builder /app/services/stream-gateway/dist ./services/stream-gateway/dist

# Install production dependencies only
RUN pnpm install --frozen-lockfile --prod

# Set environment
ENV NODE_ENV=production

# Expose health check port
EXPOSE 3000

# Run
CMD ["node", "services/stream-gateway/dist/index.js"]
