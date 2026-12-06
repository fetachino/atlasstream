FROM node:22-alpine AS build
WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund

COPY . .
ARG VITE_API_BASE=
ARG VITE_BASEMAP_MODE=offline
ARG VITE_BASEMAP_STYLE=
ENV VITE_API_BASE=$VITE_API_BASE
ENV VITE_BASEMAP_MODE=$VITE_BASEMAP_MODE
ENV VITE_BASEMAP_STYLE=$VITE_BASEMAP_STYLE
RUN npm run build

FROM nginx:1.27-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
HEALTHCHECK --interval=15s --timeout=3s --retries=5 CMD wget -qO- http://127.0.0.1/healthz || exit 1
