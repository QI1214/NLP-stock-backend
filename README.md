# StockLens Backend

Python 标准库 HTTP API，提供跨市场 Mock 行情、搜索、对比及研究问答。股票探索支持通过东方财富实时解析静态样本以外的 A 股代码和公司名（行情字段仍为 Mock）。场外信息聚合上市公司公告、财经新闻和券商研报，来源为东方财富与巨潮资讯，结果存入 SQLite。无需安装第三方依赖。

## 本地启动

```sh
python server.py
```

健康检查：http://127.0.0.1:8000/api/health 。

资讯接口：`POST /api/intel/fetch`，JSON body 为 `{"query":"600519"}`；读取接口：`GET /api/intel?query=600519&sort=relevance`。支持 `time`、`relevance` 和 `hot`；热度为发布时间、来源和数据中可用互动量的估算，不代表平台真实热度。数据默认保存在 `backend/stock_intel.sqlite3`。

服务启动后会在后台每 5 分钟自动抓取 `600519` 和 `300750` 的资讯。可通过 `STOCKLENS_AUTO_FETCH_INTERVAL` 设置间隔秒数（最短 60 秒），通过逗号分隔的 `STOCKLENS_AUTO_FETCH_QUERIES` 设置抓取代码/关键词；设为空字符串可关闭。`GET /api/intel/scheduler` 可查看配置和最近一次任务结果。定时任务仅在主服务进程启动，不会在测试导入或多 worker 初始化时启动。

可选热点搜索源使用 Tavily Search API。设置环境变量 `TAVILY_API_KEY` 后，手动及定时抓取会将搜索结果一并清洗、去重入库；未设置时其余数据源仍正常工作。来源标记为 `tavily_search`。

## Railway 部署

将本目录文件放入后端仓库根目录。仓库自带 Dockerfile 和 railway.json，使用 Dockerfile 构建；启动命令为 python -u server.py，健康检查路径为 /api/health。Docker 内监听 0.0.0.0，并读取 Railway 提供的 PORT。

生成 HTTPS 公网域名后访问 /api/health，随后将前端 config.js 中的 apiBaseUrl 设置为该域名加 /api。

前端仓库：https://github.com/QI1214/NLP-stock-frontend
