FROM node:22-alpine
WORKDIR /app

COPY package*.json ./
RUN npm ci
COPY apps/web/package*.json ./apps/web/
RUN npm --prefix apps/web ci

COPY . .
RUN npm run build && npm run web:build

EXPOSE 4100
CMD ["node", "dist/packages/core/src/bin.js"]
