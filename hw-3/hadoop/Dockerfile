FROM node:22.12.0-bullseye AS build
WORKDIR /app
RUN npm install -g pnpm@10.19.0
COPY package.json pnpm-lock.yaml tsconfig.json ./
RUN pnpm install --frozen-lockfile
COPY src ./src
RUN pnpm build

FROM node:22.12.0-alpine AS node-runtime
RUN mkdir -p /node-runtime/lib \
    && cp -L /usr/lib/libstdc++.so.6 /usr/lib/libgcc_s.so.1 /node-runtime/lib/

FROM apache/hadoop:3.4.2
RUN sudo mkdir -p /tmp/hadoop-root/dfs/name /tmp/hadoop-root/dfs/data /tmp/lab-data \
    && sudo chown -R hadoop:users /tmp/hadoop-root /tmp/lab-data
COPY --from=node-runtime /usr/local/bin/node /opt/node/node
COPY --from=node-runtime /lib/ld-musl-x86_64.so.1 /lib/ld-musl-x86_64.so.1
COPY --from=node-runtime /node-runtime/lib/ /opt/node/lib/
COPY --chmod=755 scripts/node /usr/local/bin/node
COPY --from=build /app/dist /opt/lab/dist
COPY scripts /opt/lab/scripts
