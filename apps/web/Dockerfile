FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY . .
RUN npm install --no-audit --no-fund
RUN npm run build --workspace=apps/web

EXPOSE 3000

CMD ["npm", "run", "start", "--workspace=apps/web"]
