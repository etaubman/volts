FROM node:24-bookworm-slim AS build
WORKDIR /src
COPY clients/typescript clients/typescript
COPY apps/console apps/console
RUN cd clients/typescript && npm ci && npm run build
RUN cd apps/console && npm ci && npm run build

FROM nginxinc/nginx-unprivileged:1.28-alpine AS runtime
COPY --chown=nginx:nginx docker/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build --chown=nginx:nginx /src/apps/console/dist /usr/share/nginx/html
COPY --chown=nginx:nginx LICENSE /usr/share/nginx/html/LICENSE.txt
EXPOSE 8080
HEALTHCHECK CMD wget -Y off -q -O /dev/null http://127.0.0.1:8080/ || exit 1
USER nginx
