# Minimal production image for the GeoFleet API.
FROM node:20-slim

WORKDIR /app

# Install production deps first for better Docker layer caching.
COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund

# Copy application code.
COPY server.js ./

ENV NODE_ENV=production
ENV PORT=8080
EXPOSE 8080

CMD ["node", "server.js"]
