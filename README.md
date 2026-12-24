# WeBook · 文章阅读与互动平台

用 Go 和 gRPC 实现文章热榜、阅读、点赞和评论，React 提供阅读与讨论界面。这里最值得看的是一个写入问题：**评论已经入库，浏览器却没收到响应。用户刷新后再点一次，为什么不会发出两条？**

[本地运行](#本地运行) · [评论重试](#评论重试) · [后端设计](#后端设计) · [复现与测试](#复现与测试)

![WeBook 发现页：热榜首篇、文章列表和本机书架](docs/images/discover.png)

## 本地运行

在仓库根目录打开 Windows PowerShell，准备好 **Go 1.22+**。前端产物已嵌入程序，首次构建需要下载 Go 模块。演示无需 Node.js、MySQL、Redis 或 Kafka。

```powershell
.\start.ps1 -Port 18082
```

打开 [发现页](http://127.0.0.1:18082/)，点「开始阅读」→「还没有账号？免费注册」。用测试邮箱和至少 8 个字符的临时密码注册。试试切换字号、点赞，再在文末发布、回复和删除评论。

**验证服务**：下面的命令应返回 `0`。脚本在后台运行，体验结束后执行第二行停止。

```powershell
(Invoke-RestMethod 'http://127.0.0.1:18082/articles/ranking').code
.\stop.ps1 -Port 18082
```

[演示模式](demo.go) 在一个进程里通过 gRPC 调用四个服务，保留鉴权和接口校验，用内存替代外部存储。重启后账号、点赞、评论都会重置；书架保存在浏览器。示例文章与热度来自[预置数据](library.go)。

## 评论重试

禁用按钮只能减少双击；按正文去重又会拦住用户主动发送的相同内容。WeBook 给**每次发布操作**分配一个键，只有重试才复用它。

| ① 写入已完成，浏览器未收到响应 | ② 同一标签页刷新，确认并重试 |
| --- | --- |
| ![发布结果待确认，保留原文和操作键](docs/images/pending.png) | ![返回原回执，评论列表只有一条](docs/images/confirmed.png) |

1. [评论组件](frontend/src/Discussion.tsx) 在发送前把操作键和草稿按用户、文章存入 `sessionStorage`。响应丢失后保留只读原稿，等待用户确认，不自动重发。
2. [Gin 接口](comment_handler.go) 从登录会话取用户 ID，校验 `Idempotency-Key`，通过 [gRPC](proto/comment.proto) 转交评论服务。
3. [MySQL 存储](comments.go) 在同一事务中占用 [`(uid, request_key)` 唯一键](migrations/024_comment_requests.sql)、写评论并登记评论 ID。并发重试读回同一 ID 和时间戳。

同键同内容返回原回执（`201`）；改正文、文章或回复目标返回 `409`；原评论已删除返回 `410`，不会恢复正文。不带键的旧请求和主动换键的发布不在防重范围内。

## 后端设计

浏览器只访问 Gin BFF。BFF 负责鉴权和聚合，通过 gRPC 调用用户、文章、互动、评论服务。以下是独立服务模式中的三个故障场景：

| 问题 | 处理方式 | 代码与验证 |
| --- | --- | --- |
| 点赞数查不到，正文还能读吗？ | 正文与互动并发查询。互动读取限时 100 ms；失败时标记 `degraded_fields`，不把未知值显示成 0。熔断后只放行一次恢复探测。 | [聚合](bff.go) · [熔断器](interaction_breaker.go) · [状态测试](interaction_breaker_test.go) |
| Kafka 暂时不可用，阅读事件怎么办？ | 先写 MySQL Outbox，后台按租约领取，提交事务后再投递。允许重复投递，消费端按 `event_id` 去重。 | [投递](read_outbox.go) · [消费](read_events.go) · [重试测试](read_outbox_test.go) |
| 同一评论被并发重试，如何验证？ | 内存和隔离 MySQL 8.4 使用同一套测试。24 个同键并发请求只新增 1 条，全部返回相同 ID 和时间戳。这是正确性验证，不是吞吐量测试。 | [并发契约](comment_replay_test.go) · [MySQL 集成测试](comments_mysql_test.go) |

## 复现与测试

**只装 Go 即可验证评论重试**。第一条命令应打印 `24 concurrent submissions: one committed row`，并通过 HTTP 回执丢失测试。

```powershell
go test -count=1 -v -run '^(TestConcurrentCommentReplay|TestCommentResponseLossThroughBFF)$' .
go test -count=1 ./...
go vet ./...
```

**复现截图中的故障**：先停止上面的演示，再在同一目录执行。需 Node.js 24、pnpm 11 和 Microsoft Edge。

```powershell
pnpm install --frozen-lockfile --ignore-scripts
$env:WEBOOK_PORT = '18082'
.\start.ps1 -Port 18082
try { pnpm run e2e } finally { .\stop.ps1 -Port 18082 }
```

[Playwright 测试](tests/smoke.mjs) 等服务端完成第一次写入后，只丢弃发往页面的响应。它会刷新、重试，并检查两次请求键相同、回执一致、页面只有一条评论。成功时终端显示 `PASS dropped POST response`。

<details>
<summary>独立服务、数据库迁移与前端开发</summary>

[服务入口](main.go) 中的默认本机端口：BFF 18080、文章 19090、互动 19091、用户 19092、评论 19093。演示脚本的默认端口是 18081，本文显式指定 18082。

- [后端配置与设计记录](PROJECT_GUIDE.md) 包含 MySQL、Redis、JWT 和 Kafka 的说明。新测试库使用 [schema.sql](schema.sql)；已有用户和阅读事件表但没有评论表的测试库，依次执行 [023](migrations/023_comments.sql) 和 [024](migrations/024_comment_requests.sql)。已有评论表但缺请求映射表时只执行 024。
- [评论设计与 MySQL 复验](IMPROVEMENTS.md) 说明独立测试实例的配置、事务边界及迁移顺序。
- 改动 React 源码后，先运行 `pnpm run build`，再重启演示，让 Go 重新嵌入 `frontend/dist`。

</details>
