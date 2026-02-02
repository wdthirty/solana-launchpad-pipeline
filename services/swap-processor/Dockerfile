# Build stage
FROM node:20-alpine AS builder

WORKDIR /app

# Install python for native modules (bufferutil, utf-8-validate)
RUN apk add --no-cache python3 make g++

# Copy all workspace files first (needed for proper resolution)
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json turbo.json ./
COPY packages/shared ./packages/shared
COPY services/swap-processor ./services/swap-processor

# Install pnpm
RUN npm install -g pnpm

# Install dependencies
RUN pnpm install --frozen-lockfile

# Build shared first
WORKDIR /app/packages/shared
RUN pnpm exec tsc
WORKDIR /app

# Build swap-processor
RUN pnpm --filter @solana-launchpad-pipeline/swap-processor build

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
COPY --from=builder /app/services/swap-processor/package.json ./services/swap-processor/
COPY --from=builder /app/services/swap-processor/dist ./services/swap-processor/dist

# Install production dependencies only
RUN pnpm install --frozen-lockfile --prod

# Set environment
ENV NODE_ENV=production

# Run
CMD ["node", "services/swap-processor/dist/index.js"]
