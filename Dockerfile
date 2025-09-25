FROM node:20-alpine

WORKDIR /app
COPY package*.json ./
RUN npm install --production
COPY . .
COPY ./.env.production ./.env

EXPOSE 3001 3002

CMD [ "npm","run", "start" ]