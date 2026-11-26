FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY . .
RUN npm install --no-audit --no-fund
RUN npx prisma generate --schema packages/shared/prisma/schema.prisma

EXPOSE 3001

# Run migrations first, then start the API
CMD ["sh", "-c", "npx prisma migrate deploy --schema packages/shared/prisma/schema.prisma && npm run start --workspace=apps/api"]
