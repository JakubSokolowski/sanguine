FROM oven/bun:1.2.9-slim

WORKDIR /app

COPY package.json bun.lock ./
COPY vendor ./vendor
RUN bun install --frozen-lockfile

COPY src ./src

ENTRYPOINT ["bun", "run", "/app/src/driver.ts"]
