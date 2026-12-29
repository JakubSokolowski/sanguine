FROM oven/bun:1.5.0-slim

WORKDIR /app

COPY package.json bun.lock ./
COPY vendor ./vendor
RUN bun install --frozen-lockfile

COPY src ./src

ENTRYPOINT ["bun", "run", "/app/src/driver.ts"]
