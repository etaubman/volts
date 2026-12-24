FROM node:22-bookworm-slim AS build
WORKDIR /src
COPY clients/typescript clients/typescript
COPY apps/console apps/console
RUN cd clients/typescript && npm install && npm run build
RUN cd apps/console && npm install && npm run build

FROM nginx:1.27.3-alpine AS runtime
RUN apk add --no-cache curl
COPY docker/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /src/apps/console/dist /usr/share/nginx/html
EXPOSE 8080
HEALTHCHECK CMD curl -fsS http://127.0.0.1:8080/ || exit 1
USER nginx