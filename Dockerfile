FROM node:18-alpine
WORKDIR /opt/application
COPY package.json server.js ./
# 云图压缩需要 sharp（alpine 使用 musl 预编译包）
RUN npm install --omit=dev --no-audit --no-fund
ENV DATA_DIR=/tmp/flybird-data
ENV PORT=8000
# 抖音云容器运行时固定调用 /opt/application/run.sh 启动，应用监听 8000
RUN printf '#!/bin/sh\nset -e\nexec node /opt/application/server.js\n' > /opt/application/run.sh \
    && chmod +x /opt/application/run.sh
EXPOSE 8000
CMD ["/opt/application/run.sh"]
