# WeBook · 文章阅读与互动

**本副本新增：[丢失发布回执后的幂等恢复](IMPROVEMENTS.md)**。网络超时后支持同一标签页刷新再确认，评论只写入一次。已包含构建后的前端，新副本不依赖原工程。

React + TypeScript + Vite 前端，Go / Gin BFF 与四个 gRPC 服务。客户端只访问本项目的同源接口。演示只需 Go，无需 Python、模型密钥或其他应用。

## 启动

在本目录执行：

```powershell
.\start.ps1
# 使用完成后
.\stop.ps1
```

打开 [WeBook](http://127.0.0.1:18081/)，点击「开始阅读」后注册测试账号，尝试切换字号、收藏、点赞、评论、回复、删除。也可在终端直接运行 `go run . demo`，按 Ctrl+C 停止。端口可用脚本 `-Port` 或环境变量 `WEBOOK_DEMO_PORT` 设置。

演示使用进程内 gRPC 和内存存储，重启会清空用户、点赞和评论，书架保存在当前浏览器。演示日志在 `server.log` 和 `http.log`。

## 服务模式

| 角色 | 默认地址 | 职责 |
|---|---|---|
| bff | 127.0.0.1:18080 | HTTP、登录鉴权、热榜、聚合 |
| article | 127.0.0.1:19090 | 文章详情与阅读事件 |
| interactive | 127.0.0.1:19091 | 互动读取、点赞 |
| user | 127.0.0.1:19092 | 注册与登录 |
| comment | 127.0.0.1:19093 | 评论列表、发布、回复与删除 |

独立服务使用 `go run . <角色>` 分别启动。按 [项目说明](PROJECT_GUIDE.md) 配置 MySQL、Redis、JWT 以及可选 Kafka。新空库使用 [schema.sql](schema.sql)；第 22 节旧库先运行 [023_comments.sql](migrations/023_comments.sql)，再运行 [024_comment_requests.sql](migrations/024_comment_requests.sql)。第 23 节旧库只需 024。请仅对独立测试库操作。评论服务读取 `WEBOOK_MYSQL_DSN`；BFF 不需要数据库连接。`WEBOOK_COMMENT_LISTEN_ADDR` 控制评论服务监听地址，`WEBOOK_COMMENT_RPC_ADDR` 控制 BFF 的目标地址。

## 开发与测试

```powershell
pnpm install --frozen-lockfile
pnpm run build
go test ./...
go vet ./...
# 在演示服务运行时测试浏览器交互
pnpm run e2e
```

前端热更新用 `pnpm run dev`（5173）。Go 在编译时嵌入 `frontend/dist`，前端重新构建后请重启应用。浏览器测试会检查阅读、评论等流程中的请求是否都来自当前站点。学习入口：[页面](frontend/src/main.tsx) → [评论组件](frontend/src/Discussion.tsx) → [HTTP 封装](frontend/src/api.ts) → [BFF](comment_handler.go) → [评论 RPC](comment_rpc.go) → [存储](comments.go)。
