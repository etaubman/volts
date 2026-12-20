FROM node:22-bookworm-slim AS build
WORKDIR /src
COPY clients/typescript clients/typescript
COPY apps/console apps/console
RUN cd clients/typescript && npm install && npm run build
RUN cd apps/console && npm install && npm run build

FROM node:22-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN npm install -g serve@14.2.4
COPY --from=build /src/apps/console/dist ./dist
USER node
EXPOSE 8080
HEALTHCHECK CMD curl -fsS http://127.0.0.1:8080/ || exit 1
ENTRYPOINT ["serve", "-s", "dist", "-l", "8080", "--no-clipboard"]