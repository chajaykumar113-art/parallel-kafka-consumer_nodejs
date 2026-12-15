# Runs the benchmark programs from source with tsx (no build step needed).
FROM node:24-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY tsconfig.json ./
COPY src ./src
COPY test/integration/kafka-env.ts ./test/integration/kafka-env.ts
COPY benchmarks ./benchmarks
ENV NODE_ENV=production KAFKAJS_NO_PARTITIONER_WARNING=1
