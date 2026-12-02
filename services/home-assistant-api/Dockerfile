FROM node:22-bookworm-slim

WORKDIR /app

COPY services/home-assistant-api/package*.json ./
RUN npm ci

COPY services/home-assistant-api/tsconfig.json ./
COPY services/home-assistant-api/src ./src
RUN npm run build && npm prune --omit=dev

ENV NODE_ENV=production

# Preinstall extensions so a cold API request never has to download code.
RUN node --input-type=module -e "import { DuckDBInstance } from '@duckdb/node-api'; const instance = await DuckDBInstance.create(':memory:'); const connection = await instance.connect(); await connection.run('INSTALL httpfs'); await connection.run('INSTALL iceberg'); connection.closeSync();"

EXPOSE 8000
CMD ["npm", "start"]
