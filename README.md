# 飞鸟天气 · 抖音云后端服务

零依赖 Node.js 服务，把原来需要「自有域名 + 虚拟主机」的部分全部挪到抖音云：
天气/空气质量中转、语音合成中转、订阅消息登记、每日定时推送、手机号解密。

## 一、开通（必须在浏览器里做一次）

1. 打开 https://cloud.douyin.com ，用抖音开放平台账号（haoyunfa）登录。
2. 顶部「控制台」→ 应用列表，找到「飞鸟天气助手」（AppID `ttf1cd87706fb9525501`），状态为「未开通」时点它。
3. 弹窗勾选《抖音云服务协议》→ 确认，开通 1–3 分钟完成。

> 注意：我这个运行环境的网络把抖音云的页面资源拦了，页面全白打不开，开通这一步只能你在自己设备上点。

## 二、创建服务

1. 左侧「服务列表」→「新建服务」，服务名 `flybird-api`，运行环境选 **Node.js 18**。
2. 勾两个开关：**外网入流量**（小程序要调它）、**外网出流量**（要访问 Open-Meteo、百度语音、抖音 OpenAPI）。
3. 部署方式选「Git 部署」或「镜像部署」，把这个目录推上去；也可以直接在控制台用「模板部署」再把这个 `server.js` 覆盖进去。
4. 启动命令 `node server.js`，端口 `8080`（代码里读 `PORT`，抖音云会注入）。

## 三、环境变量（服务 → 环境变量）

| 变量 | 值 |
|---|---|
| `APPID` | `ttf1cd87706fb9525501` |
| `SECRET` | 小程序 AppSecret（在开放平台「开发配置 → 密钥管理」启用后复制，只填在控制台，不要写进仓库） |
| `TMPL_ID` | `MSG22941215761477723153772741986575` |
| `PUSH_KEY` | 你自己定一串 32 位随机字符，手动推 /push 时要带 |
| `PUSH_HOUR` | `7`（每天早上 7 点推） |
| `DATA_DIR` | `/tmp/flybird-data`（容器内落盘，重启会丢，正式长期用建议接抖音云的 MySQL/Redis 组件） |

## 四、接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 健康检查，返回配置是否就绪 |
| GET | `/weather?r=forecast&latitude=30&longitude=120&...` | 天气中转，参数原样透传给 Open-Meteo |
| GET | `/weather?r=air&...` | 空气质量中转 |
| GET | `/weather?r=geo&name=绍兴` | 城市搜索中转 |
| GET | `/weather?r=tts&t=文本` | 语音合成中转，直接回 mp3 流 |
| POST | `/subscribe` | 入参 `{code,tmpl,city,nick}`，code 换 openid 后入库 |
| POST | `/phone` | 入参 `{code,encryptedData,iv}`，解密手机号，只存 `138****0000` |
| GET | `/push?key=xxx` | 手动触发一轮推送（调试用，`&force=1` 忽略当天锁） |

## 五、接进小程序

拿到抖音云分配的服务域名（形如 `https://xxx.douyincloud.com`）后，改 `utils/config.js`：

```js
const PROXY_BASE = 'https://xxx.douyincloud.com/weather';
```

`PROXY_BASE` 不再是 `example.com`，`DATA_MODE` 会自动切成 `proxy`，全站请求走抖音云中转；
同时把 `APP.phoneEnabled` 改成 `true`，登录页的「手机号快捷登录」就出现（前提是平台「获取手机号」能力审核已通过）。

## 六、还没接的

- `/weather?r=water`（水利部汛情）我留了占位：源站是 HTTP 明文、无跨域头，抖音云里要补真实站点路径才能转发，你确认要接我再填。
- 容器文件存储不持久，订阅名单正式跑起来前建议启用抖音云的 MySQL 组件，我把 `readList/writeList` 换成 SQL 即可。
