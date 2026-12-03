# StockLens Backend

Python 标准库 HTTP API，提供跨市场 Mock 行情、搜索、对比及研究问答。无需安装第三方依赖。

## 本地启动

```sh
python server.py
```

健康检查：http://127.0.0.1:8000/api/health 。

## Railway 部署

将本目录文件放入后端仓库根目录。仓库自带 Dockerfile 和 railway.json，使用 Dockerfile 构建；启动命令为 python -u server.py，健康检查路径为 /api/health。Docker 内监听 0.0.0.0，并读取 Railway 提供的 PORT。

生成 HTTPS 公网域名后访问 /api/health，随后将前端 config.js 中的 apiBaseUrl 设置为该域名加 /api。

前端仓库：https://github.com/QI1214/NLP-stock-frontend
