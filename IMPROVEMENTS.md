# 评论已经发出，但浏览器没收到回执

**复现问题**：原版禁用发布按钮只能减少双击。若数据库提交后网络中断，用户不知道是否成功，再点发布就是一次新的写入。直接按文本去重又会误伤同一用户主动重复发表的评论。改进版用一次操作一个键的方式区分两者。

## 看一次真实断流

在副本目录运行（PowerShell，Node 24、pnpm、Go、Edge）：

```powershell
pnpm install --frozen-lockfile --ignore-scripts
pnpm run build
$env:WEBOOK_PORT='58124'
.\start.ps1 -Port 58124
try { pnpm run e2e } finally { .\stop.ps1 -Port 58124 }
```

[浏览器测试](tests/smoke.mjs) 注册临时用户，发布评论时先等待真实 demo 服务完成写操作，再只向页面丢弃第一次响应；刷新页面、重新打开文章，检查只读草稿，点击“确认并重试”。两次请求键、服务端回执一致，页面只出现一条评论。之后验证独立回复换键、删除、退出。截图由测试写入 `test-results/pending-comment.png`。没有在产品接口中添加故障开关，也不需要公网账号。

只体验页面可直接使用 `.\start.ps1 -Port 58124`，打开 http://127.0.0.1:58124/ 。浏览器断网后提交、恢复联网再确认可以展示界面，但这不证明服务端已经提交；完整的回执丢失场景请用上方测试。

## 一次提交如何跨过三个边界

1. [React](frontend/src/Discussion.tsx) 在首发前生成新 UUID，并按用户和文章在 sessionStorage 暂存键、文本和必要的回复信息。网络错误时不自动重发，原稿只读。同键确认成功后重新读第一页，不重复增加总数。清除本地草稿不等于撤回，确定成功或退出时删除草稿。关闭标签页、过期登录、禁用存储不保证恢复；草稿是同源可读的明文。
2. [Gin BFF](comment_handler.go) 拒绝多个或格式不合法的 Idempotency-Key，用户 ID 只取已验证会话。可选键为 16–80 个 ASCII 字母、数字、下划线或连字符。通过 [CreateRequest.request_key](proto/comment.proto) 传入评论服务，RPC 端独立校验、去除正文首尾空格。
3. [存储](comments.go) 先在同一个 MySQL 事务中占用 `(uid, request_key)` 唯一行，再验证文章及回复目标、写入评论并登记 ID。竞争者等锁，提交后读原评论；回滚则可以重新申请。映射表不另存正文。已存在的回复即使父评论后来被删除仍可回放；首次发布则必须验证父评论仍然有效。demo 在同一互斥区模拟此约定，重启后不持久。

| 情形 | 对 POST /articles/pub/:id/comments 的响应 |
|---|---|
| 同一用户、操作键、文章、规范化正文、回复目标 | 201，返回原 ID 和原时间戳 |
| 同键改变正文、文章或回复目标 | 409，不写入 |
| 原评论已删除后重试 | 410，不恢复正文 |
| 不同用户相同键，或同用户主动换键 | 独立请求 |
| 旧客户端不携带键 | 兼容原来行为，每次调用独立，不保证防重 |

## 存储验证

```powershell
go test -count=1 ./...
go vet ./...
# 可选：本机已有 MySQL 8.4，测试只创建临时数据目录和回环端口，不访问常驻实例。
$env:WEBOOK_TEST_MYSQLD='C:\Program Files\MySQL\MySQL Server 8.4\bin\mysqld.exe'
go test -count=1 -v -run '^(TestConcurrentCommentReplay|TestCommentResponseLossThroughBFF|TestMySQLCommentStore)$' .
```

本次在 Windows 实测：Go 测试和 vet、前端构建、Edge 断流重试全部通过；[同一套并发契约测试](comment_replay_test.go) 分别在内存和隔离 MySQL 8.4 中发出 24 个同键请求，各只新增 1 行，返回相同 ID 和时间戳。独立进程的 TCP gRPC 联调也通过。上述结果是本机故障与一致性验证，不是线上吞吐或生产用户数据。

## 迁移与边界

- 新空库用 schema.sql；已有评论表的独立副本库执行 [024](migrations/024_comment_requests.sql)，已验证重复运行。它只加表，不改历史评论。上线顺序为数据库 → 全部评论服务 → BFF → Web；旧 RPC 忽略新字段，混合版本窗口不承诺幂等。
- 如需回退，停止本副本，运行原工程自己的启动脚本即可。副本库保留映射，不自动删表。每次带键成功写入多一行，未设置过期；若要回收，须先定义客户端最长重试时限，清理后再重放可能重复。
- 保证仅涵盖同一数据源、用户与键的评论落库，不涵盖跨库事务、清除草稿后重新提交、不同标签页各自生成新键或外部通知。当前假设 BFF 与 gRPC 进程之间可信。
