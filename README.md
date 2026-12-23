# StockLens Backend

本地修复版：真实A股、多源资讯、正文提取和可追溯研究。US/HK与旧版兼容接口保留Mock；前端当前使用v2目录接口。没有操作云端。

## 启动与模块

```powershell
python -m pip install -r requirements.txt
python server.py
```

从项目根目录也可 `python -m backend.server`。默认监听127.0.0.1:8000，健康接口 `/api/health`。使用Python 3.10+；PyMuPDF用于PDF解析，AkShare为可选历史适配器。

| 模块 | 职责 |
| --- | --- |
| server.py | HTTP路由、输入校验、服务启动 |
| market_data.py | 真实源、OHLCV、技术指标、缓存与相同请求合并 |
| catalog.py | 统一页面股票字段、真实A股目录及指数 |
| intel.py | 多源采集、清洗、去重、查询关联、排序 |
| documents.py | 受限来源下载、网页/PDF正文及摘录摘要 |
| research.py | 真实行情与SQLite文献检索、来源引用；未接大模型 |
| intel_jobs.py / scheduler.py | 有界后台任务、重启恢复与周期采集 |
| state_store.py | 行情缓存、任务的SQLite持久存储 |
| storage_admin.py | 存储路径检查、一致快照备份与恢复 |

## 接口与真实性

`/api/v2/stocks/search`、`/stocks/{symbol}`、`/markets/{market}/overview`、`/rankings`、`/analytics/compare` 为当前前端目录接口；A股真实，US/HK演示。详情/对比附最近60根真实日线收盘价；未知基本面为null、没有走势图则为空数组。`POST /api/v2/research/chat` 接受question和可选symbol，返回extractive_retrieval及sources。

`/api/v1/ashares/{code}/quote|history|fund-flow|comparison` 和 `/api/v1/ashares/boards` 始终为真实接口。历史支持day/1/5/15/30/60、none/qfq/hfq，1分钟仅不复权；成交量统一股、金额元。后端计算MA/BOLL/MACD/Wilder RSI；量能和涨跌停标记是规则估算。旧版v1目录/跨市场对比/研究为Mock兼容接口，不应当作真实入口。

资讯页面使用 `POST /api/intel/fetch?async=1&fulltext=1`，立即返回202后轮询 `/api/intel/jobs/{id}`；每来源自动尝试一篇正文。`POST /api/intel/content` 用id提交单篇正文任务。`GET /api/intel?query=&sort=time|relevance|hot` 查询结果。文本提取限12MB/80页/20万字符，扫描PDF未做OCR，失败保留之前成功的正文。去重后仍保存新查询关系；只有完整公司名称/代码绑定个股。

POST请求体上限1MB，长度/格式错误400，过大413，读取超时408。来源不可用返回502或带来源错误的部分结果；不制造替代行情。

## 本地持久化与配置

资讯、查询关联、任务与缓存共用 `STOCKLENS_INTEL_DB` 指定的SQLite，默认本目录stock_intel.sqlite3。正式主进程开启磁盘缓存并恢复任务；导入模块做测试不会自动启用调度或恢复。缓存最多256项（磁盘恢复也受限），源失败允许24小时成功缓存回退并标stale。故障键最多256个，失败退避5/10/20/40秒，成功清除；并发等待者共享失败结果，避免故障源请求放大。磁盘缓存读写失败不丢弃已取得的真实行情，返回cache_warning并使用内存缓存；该次数据不保证跨重启保留。任务2并发/8在途，完成历史1小时/128条。

默认周期300秒，查询600519/300750；`STOCKLENS_AUTO_FETCH_INTERVAL`、`STOCKLENS_AUTO_FETCH_QUERIES`可配置，后者空字符串关闭。周期采集默认元数据；正文按需提取。采集三源并行等待45秒，正文另计。

多角色辩论接口为 `POST /api/v2/research/debate`，仅按需调用 DeepSeek Chat Completions。Railway 后端服务添加变量 `DEEPSEEK_API_KEY`，可选 `DEEPSEEK_MODEL`（默认 `deepseek-chat`）和 `DEEPSEEK_API_BASE`（默认 `https://api.deepseek.com`），保存并重新部署。密钥只放在后端服务变量中，不要写进前端配置或仓库。

可选 `requirements-akshare.txt` + `STOCKLENS_MARKET_PROVIDER=akshare` 仅切换历史行情；默认public直连，系统代理开关 `STOCKLENS_MARKET_USE_PROXY=1`。

`python storage_admin.py backup <文件>` 使用SQLite一致快照；restore需停服务且目标库不存在。Docker含全部模块和requirements，默认数据库/data/stock_intel.sqlite3，compose提供本地命名卷。未来Railway部署需实际/data卷，路径检查会阻止缺卷启动。**本轮只改本地，未创建或验证云端卷。** 完整API与测试见根目录README。

2026-12-15 全市场扫描：探索默认扫描沪深京全部A股，真实源逐页读取、校验全页和前后股票数，成功后在完整全集排序并分页；排行榜使用完整扫描全集计算涨/跌幅榜。页面显示总数、数据源、获取时间及缓存状态。扫描或分页不完整则拒绝作为“全市场”结果，失败时不回退静态样本。一次现场扫描为5581只，目录来自新浪财经公开接口，完整快照约7.5秒（受上游与网络影响），记录见 `tests/artifacts/ashare-scan-live.json`。全市场行情数据缓存60秒；获取线程等待上限30秒；扫描是多个分页并发取得的非原子快照。无报价/停牌项保留可搜索但不进入涨跌排行榜。

A股探索、首页A股口径与涨跌榜现使用全市场扫描接口，不再将内置A股样本当作全市场范围。扫描采用公开列表源，回归涵盖完整分页、全集排序、结果缺页/重复和HTTP路由；一次HTTP联调扫描5581只（5580只有有效报价），详情见 `tests/artifacts/ashare-scan-live.json`。市场总览行业分类仍不可用，现改为全市场涨跌分布。
