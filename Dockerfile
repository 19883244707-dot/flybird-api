FROM node:18-alpine
WORKDIR /app
COPY package.json server.js ./
ENV DATA_DIR=/tmp/flybird-data
EXPOSE 8080
CMD ["node", "server.js"]
