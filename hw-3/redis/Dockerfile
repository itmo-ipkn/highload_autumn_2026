FROM node:22.14.0-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY load.mjs ./
ENTRYPOINT ["node", "load.mjs"]
