# GPT Quant Market Data Gateway

独立的 A 股 / 美股行情后台，为两个静态工作台提供 REST 快照和 WebSocket 增量推送。

## 当前免费数据层级（必须区分覆盖与实时性）

| 市场 | 覆盖 | 更新方式 | 真实性边界 |
|---|---|---|---|
| A 股 | 上游返回的沪深京全量股票（目标 5000+） | AKShare/Eastmoney 全市场快照，默认每 300 秒尝试一次；一次抓取本身可能耗时约 60–70 秒；失败后按 5/10/20/30 分钟退避 | 公共接口无 SLA，可能限流；当前接口未提供逐证券交易所时间戳，系统只记录服务器接收时间 |
| 美股全市场 | AKShare/Eastmoney 返回的上市公司集合 | 默认每 900 秒拉取一次快照 | 文档说明约 15 分钟延迟；不是逐笔实时 |
| 美股实时叠加 | Alpaca IEX 最多 30 个订阅代码 | WebSocket 收到即推送 trades / quotes / minute bars | 仅 IEX 单一交易场所，不是 SIP 全市场合并行情 |

这套免费方案能把 A 股全市场和美股广泛股票列表纳入观察，但**不能**同时提供 5000+ 股票逐笔实时、完整交易所盘口、完整资金流和全美 SIP 实时行情。缺失字段保持 null；不使用随机数、估算值或旧值冒充最新报价。

AKShare 公共接口可能被限流或改变字段；遇到错误时后台保留上一批数据，但健康检查会显示缓存年龄，前端应据此识别过期数据。不要把服务器接收时间误认为交易所行情时间。

## 环境变量

复制 `.env.example`。Alpaca Key/Secret 仅放在后台托管服务的加密环境变量中，绝不能写入前端 HTML、JavaScript 或 GitHub Pages。

- `ASHARE_POLL_SECONDS=300`：A 股全量快照尝试间隔，代码强制不低于 300 秒；失败后指数退避，避免触发上游 IP 限流。
- `US_UNIVERSE_POLL_SECONDS=900`：美股全量延迟快照间隔，代码强制不低于 900 秒；上游约 15 分钟延迟，更频繁轮询不会让行情变实时。
- `ALPACA_API_KEY` / `ALPACA_SECRET_KEY`：可选；缺少时只提供美股全量延迟快照。
- `US_SYMBOLS`：Alpaca IEX 实时订阅代码，最多 30 个。
- `CORS_ORIGINS`：前端域名白名单；上线时建议填写两个 GitHub Pages 域名，不要长期使用通配符。

## 本地运行

```bash
cd backend
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

## API

- `GET /` 服务信息
- `GET /health` 数据源状态、缓存数量、缓存年龄、订阅限制
- `GET /snapshot/A` A 股全市场缓存
- `GET /snapshot/US_ALL` 美股全市场延迟缓存
- `GET /snapshot/US` Alpaca IEX 实时订阅缓存
- `WS /ws` 首次连接发送缓存快照；后续发送 `snapshot_update` 批量快照和 `quote` 实时增量

## 部署（Render 免费试运行）

GitHub Pages 只能托管静态文件，不能运行 Python 后台或 WebSocket。本仓库根目录已提供 `render.yaml` Blueprint：

1. 打开 `https://render.com/deploy?repo=https://github.com/1083237708-creator/gpt-sites`，登录/注册 Render。
2. 按 Blueprint 创建 `gpt-quant-market-gateway`，选择 Free。
3. 如需美股实时叠加，在 Render 环境变量中填写 `ALPACA_API_KEY` 和 `ALPACA_SECRET_KEY`；密钥不要写入仓库或网页。
4. 部署完成后复制 Render 分配的 `https://....onrender.com` 域名。
5. 打开 A 股和美股工作台，在“行情后台 HTTPS 地址”输入该域名，点击连接。

工作台会每 25 秒发送一次 WebSocket 心跳。Render 免费 Web Service 在收到现有 WebSocket 消息时不会因空闲而休眠；但没有浏览器连接且 15 分钟无入站流量时会休眠，重新唤醒通常约需一分钟。免费实例每月有 750 小时额度，可能被平台重启，不能承诺无人访问时持续采集或 7×24 小时不间断。参见 [Render Free 文档](https://render.com/docs/free)。

部署成功后需核验 `/health` 的 A 股行数、US_ALL 行数和更新时间；不能只凭网页打开就认定数据链路正常。

## 后续升级顺序

1. 多数据源容错与字段映射校验（A 股东方财富 / 新浪备用）。
2. 交易所时间戳、序列号、重复/乱序检测和数据质量评分。
3. 按需订阅个股盘口、逐笔、分钟 K 线；避免对 5000+ 只股票逐只高频请求。
4. 付费授权数据源接入后，再提升全市场实时速度与盘口完整性。
