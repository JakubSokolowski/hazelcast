FROM node:22-slim

WORKDIR /app
RUN printf '{"name":"hazelcast-savescum-driver","private":true,"type":"module"}\n' > /app/package.json \
    && npm install --no-audit --no-fund hazelcast-client@5.7.0

COPY savescum.ts /app/savescum.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["node", "--experimental-strip-types", "/app/driver.ts"]
