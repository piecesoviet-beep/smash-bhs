FROM node:24-slim

WORKDIR /app

Copy both package files before installing
COPY package.json package-lock.json ./

RUN npm ci

Copy the rest of your app
COPY . .

RUN npm run build

CMD ["npm", "start"]
