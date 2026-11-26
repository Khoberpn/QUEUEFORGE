FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY . .
RUN npm install --no-audit --no-fund
RUN npx prisma generate --schema packages/shared/prisma/schema.prisma

EXPOSE 3002

CMD ["npm", "run", "start", "--workspace=apps/worker"]
