# WeBook 重建版：22 节递进式项目说明

本副本的 UI 和第 23 号迁移见 [启动说明](README.md)。评论现为第 4 个 gRPC 服务 [CommentService](proto/comment.proto)，独立启动命令 `go run . comment`，默认地址 `127.0.0.1:19093`。下文保留历史课程说明，历史压测证据位于原项目。

这份文档不按 Gin、MySQL、Kafka 的技术名词分章，而按**一个后端项目为什么不得不长出下一层**的顺序来读。始终拿同一个例子做参照：**用户 7 打开文章 42**。一开始只要返回正文；后来要识别读者、拼互动、允许点赞、记录阅读；最后要证明这些改动在故障下确实有用。

这里是教学重建版，不是对原版所有模块的复刻。第 21 节补齐了邮箱注册、密码登录和按会话退出，第 22 节补齐 Kafka 生产端可靠投递；生产部署、热榜定时调度仍不在主线里。早期课程的实现有的已被后续覆盖，本文会区分**当时的最小版本**和**最终源码**。

## 一、最终目录

下面展开应用代码，合并显示重复的课程证据目录。`lesson18-benchmark/evidence-verified` 才是用于报告的完整压测运行；同级的 `evidence`、`evidence-final` 是未完成的早期试跑，不作为结论依据。

```text
WeBook-rebuild/
├─ PROJECT_GUIDE.md                       # 本文：目录、22 节设计路径、逐节踩坑、手撕难点
├─ main.go                                # 根据参数选择进程角色；HTTP 响应 DTO
├─ bff.go                                 # Gin 路由、启动装配、详情的两路 RPC 聚合
├─ article_rpc.go                         # 文章 gRPC 入口及文章服务启动
├─ article_service.go                     # 文章业务、成功读取后创建阅读事件
├─ article_repository.go                  # 正文查询的 MySQL 实现
├─ article_cache.go                       # Redis Cache-Aside、同文章并发回源合并
├─ database.go                            # MySQL 连接池初始化、参数和 Ping
├─ server_lifecycle.go                    # 地址配置、信号和 HTTP/gRPC 有界停机
├─ article_like.go                        # 点赞/取消点赞的 HTTP 入口
├─ interactive_rpc.go                     # 互动 gRPC Get / SetLike
├─ interaction_repository.go              # 查询计数和读者点赞状态；事务维护关系与计数
├─ interaction_breaker.go                 # 可选互动读的超时与熔断
├─ interaction_breaker_test.go            # 半开探针、状态轮次等单元测试
├─ user_handler.go                        # HTTP 注册与登录，BFF 签发登录令牌
├─ user_rpc.go                            # User 进程、gRPC 入口和错误映射
├─ user_service.go                        # 邮箱规范化、注册、密码校验
├─ user_repository.go                     # MySQL 创建账号与查询
├─ user_test.go                           # 登录、校验、响应和 JWT 测试
├─ migrations/021_users.sql               # 第 20 节存量库升级
├─ jwt_auth.go                            # 验签、会话检查、退出路由的处理函数
├─ dev_token.go                           # 本机签发练习令牌，不是 HTTP 登录接口
├─ redis_sessions.go                      # Redis 会话撤销记录与 TTL
├─ read_events.go                         # Sarama 生产/消费、event_id 与读取计数事务
├─ read_outbox.go                         # 持久化待发表、领取租约、失败重试和 ACK 清理
├─ read_producer.go                       # Article 后台 Kafka 投递
├─ read_outbox_test.go                    # 事件入库契约、重试、租约测试
├─ migrations/022_read_event_outbox.sql   # 第 21 节旧库升级
├─ read_dlq.go                            # 死信格式与等待 Kafka ACK 的同步发送器
├─ engineering_test.go                    # 连接配置、半开恢复、HTTP/gRPC 停机测试
├─ engineering_integration_test.go        # 真实 MySQL、Redis、Kafka 验收
├─ ranking.go                             # MySQL 热度计算、Redis 快照读写、手动刷新
├─ ranking_handler.go                     # 热榜 HTTP 入口与兜底分支
├─ ranking_local.go                       # 本进程中的有界旧快照
├─ ranking_local_test.go                  # 冷缓存、空榜、时间边界、迟到旧结果测试
├─ schema.sql                             # 7 张 MySQL 表、练习数据、计数回填
├─ proto/
│  ├─ article.proto
│  ├─ interactive.proto
│  └─ user.proto
├─ api/
│  ├─ articlev1/                          # article.pb.go、article_grpc.pb.go
│  ├─ userv1/                             # user.pb.go、user_grpc.pb.go
│  └─ interactivev1/                      # interactive.pb.go、interactive_grpc.pb.go
├─ buf.gen.yaml                           # Protobuf/Go gRPC 代码生成配置
├─ go.mod / go.sum                        # 模块依赖声明与校验和
├─ lesson02-evidence/ … lesson17-evidence/ # 对应各课的差异、验证脚本与回滚证据
│                                         # 常见子目录：baseline/、modified/、rollback-check/
├─ lesson18-benchmark/
│  ├─ Benchmark.ps1                       # 配置隔离进程、运行四轮、汇总并记录 RPC 到达
│  ├─ loadgen.go                          # 按固定到达率发 HTTP 请求并写逐条 CSV
│  ├─ baseline_pubdetail.go.txt           # 压测 A 组的串行处理器
│  ├─ REPORT.md / DEMO.md / RESUME.md      # 报告、约四分钟演示稿、简历表述
│  ├─ evidence/、evidence-final/          # 未完成试跑，不参与统计
│  └─ evidence-verified/                 # A1/B1/B2/A2、summary、rounds、manifest、差异及日志
├─ lesson19-20-evidence/                   # 工程化验证、Redis 正文缓存、Kafka DLQ 的脚本与日志
├─ lesson22-evidence/                      # 生产端离线、重启和 ACK 空窗验证
└─ lesson21-evidence/                      # 注册、登录、迁移和四进程验收
```

### 最终链路怎么连？

```text
注册登录  → BFF → User gRPC → MySQL users；登录成功后由 BFF 签发 JWT
退出登录  → BFF → Redis 记录本次登录的撤销状态，其他会话不受影响

详情请求  → BFF: JWT + Redis 会话检查
              ├─ Article gRPC → Redis 正文缓存（未命中/失败则合并回源 MySQL）
              │                   └─ 正文取到后 → MySQL 待发表 → 后台投递 Kafka → read-counter
              │                                    ├─ 合法事件 → MySQL 阅读计数事务
              │                                    └─ 坏数据 → Kafka 死信 Topic
              └─ Interactive.Get gRPC → MySQL 点赞计数 + 当前用户点赞状态
                  这一路可选：短超时、熔断、失败只降级互动

点赞请求  → BFF: JWT + Redis 会话检查 → Interactive.SetLike gRPC
              └─ 一个 MySQL 事务：点赞关系变化 + 点赞计数变化

热榜生成  → rank-refresh 读取 MySQL 中的正文/阅读/点赞数据 → Redis 写整份快照
热榜查询  → BFF 优先读 Redis；失败才试本进程上一份且未超龄的快照
```

四个常驻业务入口是 `bff`（HTTP `18080`）、`article`（gRPC `19090`）、`interactive`（gRPC `19091`）、`user`（gRPC `19092`），另有独立消费者 `read-counter`、单次执行的 `rank-refresh` 和本机工具 `dev-token UID`。它们不是七个仓库，而是同一个 `main.go` 根据参数启动不同角色。BFF 需要 `WEBOOK_JWT_SECRET` 和 `WEBOOK_REDIS_ADDR`；文章、互动、用户服务需要 `WEBOOK_MYSQL_DSN`；文章服务可选 `WEBOOK_REDIS_ADDR` 启用正文缓存，配置 `WEBOOK_KAFKA_BROKERS` 才会启用事件投递，消费者则同时需要 MySQL 和 Kafka 的配置；DLQ Topic 需要预建。热榜刷新需要 MySQL 与 Redis。

最终的 [schema.sql](D:/Desktop/work/WeBook-rebuild-login/schema.sql) 定义七张业务表：`read_event_outbox` 存待投递阅读事件，`users` 存账号和密码哈希，`published_articles` 存正文，`article_likes` 存点赞关系，`article_like_counts` 存点赞总数，`article_read_counts` 存阅读总数，`processed_read_events` 记录已处理事件 ID。Redis 的会话撤销键、热榜键和 Kafka 的 Topic 都不算 MySQL 表。初始化脚本用于练习数据库，不是给已有数据库自动升级的迁移程序。

## 二、按 22 节的顺序读：每一层为什么出现？

### 第 01 节 · 先让一个 GET 返回正文

**问题：**还没有数据库、服务和认证，怎么知道 URL 确实走到了自己的代码？  
**搭法：**用一个 `main.go` 建 Gin 路由组，注册 `GET /articles/pub/:id`；`ctx.Param("id")` 取到字符串，再用 `strconv.ParseInt` 解析。文章 42 先写死，响应拆成统一外壳 `Result` 和前端数据 `ArticleVO`。  
**验收与下一步：**先让 `42` 成功、`abc` 命中参数错误。最初沿用原项目的 HTTP 200 加业务码习惯，练习版后续把参数错误改为 400。接口通了，但 handler 同时管 HTTP 和文章数据，下一节拆开。

### 第 02 节 · 把文章查询从 handler 里拿出来

**问题：**为什么路由处理函数要知道文章只存在于一条写死的数据里？  
**搭法：**先做基于内存 map 的 `ArticleService`，通过 `NewArticleHandler(svc)` 把对象交给 handler。启动时 Gin 绑定 `h.PubDetail`，请求来时才把这次的 `ctx` 交给它。`h` 存依赖，不存当前用户或文章 ID。  
**验收与下一步：**URL 和成功 JSON 不变；参数格式不对是 400，查询不到是 404。拿到了可独立调用的业务层，但内存数据无法持久化，才需要 Repository。

### 第 03 节 · 接真实 MySQL，而不是让 handler 写 SQL

**问题：**要换存储，是否要改一遍 HTTP 层？  
**搭法：**业务层只要求 `ArticleRepository` 能查文章；启动代码明确把 `NewMySQLArticleRepository(db)` 的结果传给业务对象。SQL 仍在 Repository，`QueryRowContext(...).Scan(...)` 用字段顺序装数据。`sql.ErrNoRows` 翻成 `ErrArticleNotFound`，连接或查询故障不冒充「查无此文」。  
**验收与下一步：**直接更新 MySQL 正文，不重启 BFF，下一次 GET 读到新值；停库是 500，不是 404。[第 03 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson03-evidence/VERIFICATION.txt)。至此调用仍在同一进程，下一节才把文章服务拆出去。

### 第 04 节 · 把本地方法调用移到 gRPC 边界上

**问题：**文章服务拆成独立进程后，BFF 不能拿着原来的 Go 指针直接调用。  
**搭法：**先写 [article.proto](D:/Desktop/work/WeBook-rebuild-login/proto/article.proto)，再生成消息类型、客户端和服务端承接代码。BFF 启动时把生成的客户端装进 `h.svc`；文章进程则把手写的业务对象装进 `a.svc`。跨进程传的是 Protobuf，不是原来的业务结构体或错误对象。  
**验收与下一步：**不把 MySQL DSN 给 BFF，仍能跨 gRPC 读正文。找不到文章走「业务错误 → gRPC NotFound → HTTP 404」。能问「是哪篇」了，接下来要知道「谁在看」。

### 第 05 节 · 先取得可信用户身份，再把它传下去

**问题：**如果从 URL 读 `uid`，调用方随手改一个数字就能被当成另一个用户。  
**搭法：**用本地命令签练习 JWT；`RequireLogin` 验证后把 `UserClaims` 存入本次 Gin Context。`PubDetail` 从这里读取 UID，再显式写进 gRPC 消息。文章 ID 仍来自路径，两者来源不同。  
**验收与下一步：**真实测试中令牌是用户 7，即使 URL 带 `uid=999`，文章服务收到的仍是 `7`；缺失令牌或密钥不匹配不发正文 RPC。[第 05 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson05-evidence/VERIFICATION.txt)。但 JWT 没过期时，单靠验签还不知道用户已经退出。

### 第 06 节 · Redis 会话撤销，让退出不用等 JWT 自己过期

**问题：**用户退出后，手里那张签名正确、尚未过期的令牌为何还能用？  
**搭法：**每次签发带一个 `ssid`。退出写 `webook:revoked:<ssid>`，TTL 使用令牌剩余有效期；后续验签成功还要检查撤销记录。用 `ssid` 而非 `uid`，因为我们只注销当前会话。  
**验收与下一步：**同用户两张令牌，一张退出后 401，另一张仍可用；Redis 故障回 503，不把「没查清」当成「没撤销」。身份可靠以后，`uid` 才能用于读者自己的点赞状态。

### 第 07 节 · 接入互动读取，先把两路串行走明白

**问题：**同一篇文章的赞数可以共用，但「我点过没有」必须按读者查。  
**搭法：**新增 [interactive.proto](D:/Desktop/work/WeBook-rebuild-login/proto/interactive.proto) 和互动进程，BFF 明确创建第二个客户端 `h.intrSvc`。这节先查正文再查互动；当时用关系表聚合总赞数，并判断当前用户是否点赞。  
**验收与下一步：**文章 42 有 2 个赞，用户 7 的 `liked=true`，用户 8 的 `liked=false`；文章 44 真查到 0 个赞。只停互动服务，BFF 却把已经拿到的正文变成整页 500。这是聚合策略的问题，不是正文被 gRPC 清掉了。

### 第 08 节 · 让可选结果失败，不再否决必需结果

**问题：**正文已成功，互动失败时为什么要返回整页失败？  
**搭法：**保持串行，只去掉互动错误分支的提前返回；正文之后照常写入响应。用 `*InteractionVO` 区分 `interaction:null` 和 `{"like_count":0,"liked":false}`，缺失时附 `degraded_fields`。  
**验收与下一步：**同样只停互动，文章 42 由 500 变为 200、有正文、互动未知；43 不存在仍是 404。解决了「回什么」，但如果下游只是慢，正文仍可能被拖到共享截止时间。

### 第 09 节 · 给互动自己的等待预算

**问题：**能降级不等于能快回；互动等锁时，用户还可能白等近两秒。  
**搭法：**在原来的两路 RPC 共享 2 秒预算下，为互动派生最多 100 ms 的子 Context。它仍继承 HTTP 取消和父级截止时间，不能把总预算延后。先不改并发。  
**验收与下一步：**只锁 MySQL 互动表而不停服务，同样返回正文，单次端到端对照约从 `2,010 ms` 到 `109 ms`；这是故障实验，不是 P95。[第 09 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson09-evidence/VERIFICATION.txt)。既然两路参数早已齐备，下一节让等待重叠。

### 第 10 节 · 并发两路 RPC，但不对称地处理错误

**问题：**串行等待相加；直接并发又有可能让互动错误取消正文。  
**搭法：**`errgroup.WithContext` 并发发起两路。正文错误返回给 group；互动错误单独保存到 `intrErr`，回调向 group 返回 `nil`。外层等 `Wait` 之后再读结果并组装 JSON。  
**验收与下一步：**双表加锁时，实测正文未完成前，互动已开始查询并超时；解锁后仍拿到正文。取舍是互动的 100 ms 更早开始，正文尚未确定存在时也可能已发出互动。并发解决的是重叠等待，不限制持续故障时的下游流量。

### 第 11 节 · 持续故障时，有些请求就不发了

**问题：**100 ms 仍是一次真实调用；如果每条请求都打到已故障的服务，下游没有机会喘息。  
**搭法：**把熔断器放在可复用的 `ArticleHandler` 上，只包住 `Interactive.Get`。连续 3 次计入失败后打开 2 秒，冷却后只允许一个探针；互斥锁保护状态，`generation` 拒绝旧轮次的迟到结果。  
**验收与下一步：**8 条故障请求都返回正文，实际互动 RPC 从 8 降到 3，其余 5 条短路；恢复时探针和后续查询都能拿到互动。[第 11 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson11-evidence/VERIFICATION.txt)。读链路稳住了，下一步转向写入，写失败不能照搬读降级。

### 第 12 节 · 加点赞写接口，先对一份关系数据做到幂等

**问题：**网络重试时，两个点赞请求是「再加一次」还是「保证已经点过」？  
**搭法：**`POST /articles/pub/like` 传目标状态 `like:true/false`；`*bool` 区分漏传与明确取消。用户 ID 只取认证结果，BFF 直接调用 `SetLike`，不借用互动读的熔断。第 12 节阶段只维护关系表，复合主键防重复，取消允许删到零行。  
**验收与下一步：**同用户并发 20 次点赞后只有一条关系，并发取消后恢复零行，重赞又是一行。此时读赞数仍现场计数：下一节把总数单独存下来，才会出现两份数据如何一致的问题。

### 第 13 节 · 单独存总赞数，再用状态变化和事务保证一致

**问题：**重复请求如果无条件更新总数，即使在事务里，仍然会把数加错；只改了一张表又会造成两份数据不一致。  
**搭法：**初始化 `article_like_counts`：`LEFT JOIN` 保留零点赞文章，`COUNT(l.user_id)` 不数右侧的 `NULL`。更新时先锁当前文章计数行，再用插入结果或删除行数算 `delta`，两表在同一个 `*sql.Tx` 中提交。读总赞数用计数表，`liked` 仍用 `EXISTS` 查关系。  
**验收与下一步：**并发批次后两表为 `1→0→1`；用触发器只拒绝计数更新，验证先前的插入/删除也跟着回滚。[第 13 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson13-evidence/VERIFICATION.txt)。点赞是用户主动写入；阅读计数可以不挡住正文，就有了异步化的理由。

### 第 14 节 · 让 Kafka 承接阅读事件，别让正文等计数落库

**问题：**如果每次打开正文都同步更新阅读数，计数慢会拖到正文。  
**搭法：**文章查成功才产生阅读事件。业务 `ReadEvent` 序列化后放入 Sarama `ProducerMessage` 的 `Value`，文章 ID 放 `Key`。BFF 等的是文章返回；独立 `read-counter` 消费后加阅读数，SQL 成功才 `MarkMessage`。投递给本地异步生产者不等于 broker 已确认。  
**验收与下一步：**消费者尚未启动，两次 GET 已经 200，Kafka 已有两条消息，MySQL 阅读数仍是 0；启动消费者后变成 2。正常流通证明之后，就要处理「SQL 写好了但 offset 还没提交」的空档。

### 第 15 节 · 同一条事件重读，不重复加阅读数

**问题：**相同 `article_id` 与 `uid` 可能是两次真实阅读，也可能是同一消息重放，不能用它俩去重。  
**搭法：**在生产时生成 `event_id`，消费者不重新生成。`applyRead` 把「插入已处理事件记录」和「阅读数加 1」放进同一个事务；唯一键冲突表示已成功处理，可以跳过计数并标记进度；真实失败不标记。  
**验收与下一步：**真实 SQL 失败后计数和去重行均为 0，消费组不推进；随后精确在 MySQL 提交后、真正标记 offset 前强杀，重启后基线把两次阅读记成 3，新版记成 2。[第 15 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson15-evidence/VERIFICATION.txt)。两种计数都能读了，下一步把它们变成面向读者的榜单。

### 第 16 节 · 把算榜和读榜拆开

**问题：**每次 GET 都对相同文章重新关联、算分、排序，结果重复计算。  
**搭法：**`rank-refresh` 手动运行一次，MySQL 按「阅读数 + 5 × 点赞数」取前 10，同分按文章 ID 升序。把列表和 `generated_at` 用一次 Redis `SET` 写成快照；公开热榜 GET 只读 Redis，不查 MySQL、不依赖登录中间件。  
**验收与下一步：**给文章 44 改阅读数后，Redis 里的榜不立刻变；再次刷新，名次和生成时间才更新。MySQL 停机能读已存在的 Redis 榜，但 Redis 再停时这一版返回 503。这个 503 是下一节要处理的。

### 第 17 节 · 有条件地用本地旧榜兜底

**问题：**Redis 短暂故障时能不能返回上次的榜，又不把陈旧信息装成最新？  
**搭法：**实例先成功读 Redis 才有内存快照；失败或键缺失时，兜底只接受距原 `generated_at` 不超过 10 分钟的快照，并返回 `stale:true`。成功读到的真实空榜仍是空数组，不等于缓存没命中。  
**验收与下一步：**暖实例停 Redis 仍回旧榜；冷启动或 11 分钟旧快照则回 503；恢复 Redis 并刷新后回新榜，标记恢复为 `stale:false`。[第 17 节验证](D:/Desktop/work/WeBook-rebuild-login/lesson17-evidence/VERIFICATION.txt)。至此故障行为分支已经明确，最后要用同环境证明收益。

### 第 18 节 · 同负载跑 A/B，最后才给出指标

**问题：**返回 200、日志看起来很快，能否证明正文被保住、服务真的少收到 RPC？  
**搭法：**同一套 MySQL、Redis、gRPC，用临时副本构建 A（第 7 节串行、互动失败整页失败）和 B（第 18 节当时的详情链路，早于第 19–20 节补强）。固定每秒 25 条、按 A/B/B/A 跑四轮；只阻塞互动表，正文成功检查 HTTP、业务码、文章 ID 和内容，实际互动 RPC 在服务端入口计数。  
**实测：**两版故障期各 300 条；正文 `0/300 → 300/300`，互动 RPC `300 → 14`，全请求 P95 `2002.295 ms → 3.497 ms`。A 没有成功正文 P95；B 的 P99 为 `103.797 ms`，故障时完整互动仍为零。它证明这组故障下的整体效果，不是生产容量上限，也不是单独某个机制的收益。[报告](D:/Desktop/work/WeBook-rebuild-login/lesson18-benchmark/REPORT.md) · [原始汇总](D:/Desktop/work/WeBook-rebuild-login/lesson18-benchmark/evidence-verified/summary.csv)。

### 第 19 节 · 让服务可配置、停得下来、熔断器能恢复

这节只解决「服务怎么运行」，不碰正文和互动 RPC 的业务语义。先看启动，再看停机，最后缩小到一条请求内部的资源释放。

#### 1. 启动：不是限请求数，是限每个进程持有多少 MySQL 连接

**前置**：`main` 按命令行参数选角色。Article、Interactive、Read Counter、Rank Refresh 各自调用 `openMySQL`；BFF 不直连 MySQL。比如 `runInteractiveServer → openMySQL → NewMySQLInteractionRepository(db)`。`db` 是 `*sql.DB`，可以被多个请求共享。

旧版只有 `sql.Open` 和 `PingContext`：

```go
func openMySQL(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
```

关键问题是：启动时能连通，并不代表高并发时连接数可控。先从环境读四个参数，再在 `PingContext` 前应用它们。

```go
func readMySQLPoolConfig() (mysqlPoolConfig, error) {
	cfg := mysqlPoolConfig{16, 8, 3 * time.Minute, time.Minute}
	for _, option := range []struct {
		key    string
		target *int
	}{
		{"WEBOOK_MYSQL_MAX_OPEN_CONNS", &cfg.maxOpen},
		{"WEBOOK_MYSQL_MAX_IDLE_CONNS", &cfg.maxIdle},
	} {
		if raw := os.Getenv(option.key); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 0 {
				return cfg, fmt.Errorf("%s must be a non-negative integer", option.key)
			}
			*option.target = n
		}
	}
	if cfg.maxOpen == 0 || cfg.maxIdle > cfg.maxOpen {
		return cfg, fmt.Errorf("MySQL pool requires maxOpen > 0 and 0 <= maxIdle <= maxOpen")
	}

	for _, option := range []struct {
		key    string
		target *time.Duration
	}{
		{"WEBOOK_MYSQL_CONN_MAX_LIFETIME", &cfg.maxLifetime},
		{"WEBOOK_MYSQL_CONN_MAX_IDLE_TIME", &cfg.maxIdleTime},
	} {
		if raw := os.Getenv(option.key); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d <= 0 {
				return cfg, fmt.Errorf("%s must be a positive duration, e.g. 30s", option.key)
			}
			*option.target = d
		}
	}
	return cfg, nil
}
```

```go
func openMySQL(dsn string) (*sql.DB, error) {
	cfg, err := readMySQLPoolConfig()
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// sql.DB 是连接池；每个进程只建立一份，再注入到仓库。
	db.SetMaxOpenConns(cfg.maxOpen)
	db.SetMaxIdleConns(cfg.maxIdle)
	db.SetConnMaxLifetime(cfg.maxLifetime)
	db.SetConnMaxIdleTime(cfg.maxIdleTime)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
```

| 环境变量 | 默认 | 作用 |
|---|---:|---|
| `WEBOOK_MYSQL_MAX_OPEN_CONNS` | 16 | 单个池打开的连接总上限，包含在用和空闲 |
| `WEBOOK_MYSQL_MAX_IDLE_CONNS` | 8 | 最多留多少条空闲连接；设 0 不保留 |
| `WEBOOK_MYSQL_CONN_MAX_LIFETIME` | 3m | 连接复用的最长寿命，不是 SQL 执行超时 |
| `WEBOOK_MYSQL_CONN_MAX_IDLE_TIME` | 1m | 连接闲置多久可被清理，不是连接等待超时 |

**八股**：`sql.Open` 主要建立连接池句柄；`PingContext` 验证连通性。池满时调用方等可用连接，等待受自己的 Context 约束。线上要按实例和进程数合计预算，关注 `WaitCount`、`WaitDuration`、MySQL 连接使用量；单进程 16 不代表全系统 16。

#### 2. 启动接到停机：监听谁、拨号谁，是两个配置

旧版 BFF 在固定地址拨两路 gRPC，最后 `server.Run("127.0.0.1:18080")`；两个 gRPC 服务直接 `Serve(listener)`。新版本先显式拿到 listener、再把它交给生命周期函数。

```go
func envAddress(name, fallback string) string {
	if addr := os.Getenv(name); addr != "" {
		return addr
	}
	return fallback
}
```

| 环境变量 | 默认 | 由谁读 |
|---|---|---|
| `WEBOOK_HTTP_ADDR` | 127.0.0.1:18080 | BFF，开 HTTP 监听 |
| `WEBOOK_ARTICLE_LISTEN_ADDR` | 127.0.0.1:19090 | Article，开 gRPC 监听 |
| `WEBOOK_INTERACTIVE_LISTEN_ADDR` | 127.0.0.1:19091 | Interactive，开 gRPC 监听 |
| `WEBOOK_ARTICLE_RPC_ADDR` | 127.0.0.1:19090 | BFF，拨号找 Article |
| `WEBOOK_INTERACTIVE_RPC_ADDR` | 127.0.0.1:19091 | BFF，拨号找 Interactive |

比如 Article 在自身机器上监听 `0.0.0.0:19090`，BFF 则拨可解析的服务名 `article:19090`，不是拨 `0.0.0.0`。不填环境变量，原本机用法照旧。

```go
func runBFF() error {
	key, err := readJWTKey()
	if err != nil {
		return err
	}
	redisAddr := os.Getenv("WEBOOK_REDIS_ADDR")
	if redisAddr == "" {
		return fmt.Errorf("set WEBOOK_REDIS_ADDR before starting the BFF")
	}
	redisClient := redis.NewClient(&redis.Options{
		Addr:                  redisAddr,
		ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()

	sessions := NewRedisSessions(redisClient)
	auth := NewJWTAuth(key, sessions)

	cc, err := grpc.NewClient(envAddress("WEBOOK_ARTICLE_RPC_ADDR", articleRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer cc.Close()

	client := articlev1.NewArticleServiceClient(cc)

	intrCC, err := grpc.NewClient(envAddress("WEBOOK_INTERACTIVE_RPC_ADDR", interactiveRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer intrCC.Close()

	intrClient := interactivev1.NewInteractiveServiceClient(intrCC)
	rankCache := NewRankingCache(redisClient)
	rankHandler := NewRankingHandler(rankCache)
	server := newRouter(client, intrClient, auth, rankHandler)
	listener, err := net.Listen("tcp", envAddress("WEBOOK_HTTP_ADDR", "127.0.0.1:18080"))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveHTTP(ctx, listener, &http.Server{Handler: server, ReadHeaderTimeout: 5 * time.Second}, shutdownGrace)
}
```

```go
func runInteractiveServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return fmt.Errorf("set WEBOOK_MYSQL_DSN before starting the interactive server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	repo := NewMySQLInteractionRepository(db)
	handler := &InteractiveRPCServer{repo: repo}
	server := grpc.NewServer()
	interactivev1.RegisterInteractiveServiceServer(server, handler)

	listener, err := net.Listen("tcp", envAddress("WEBOOK_INTERACTIVE_LISTEN_ADDR", interactiveRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
```

文章进程也用同一套 `serveGRPC`；它的完整启动函数放到第 20 课，因为那里还要讲 Redis 仓库是在哪注入的。

**八股**：Gin 的 Engine 是 `http.Handler`，不是监听 socket 的所有者。我们创建 `http.Server{Handler: server}`，保留控制停机的句柄；gRPC 的 `grpc.Server` 则已经是服务端对象。`grpc.NewClient` 构造的是客户端连接对象，不等于启动时同步拨通。

#### 3. 停机：先停止接新请求，再等正在跑的请求

`shutdownSignal` 把 Ctrl+C / SIGTERM 变成 Context 取消；生产排空预算是 `shutdownGrace = 5 * time.Second`。

```go
func shutdownSignal() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
```

```go
func serveHTTP(ctx context.Context, listener net.Listener, server *http.Server, grace time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}

	// 信号的 ctx 已取消，排空需要独立的时间预算。
	drain, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		log.Printf("HTTP graceful shutdown: %v; closing connections", err)
		_ = server.Close()
	}
	if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
```

```go
func serveGRPC(ctx context.Context, listener net.Listener, server *grpc.Server, grace time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	select {
	case err := <-done:
		server.Stop()
		return err
	case <-ctx.Done():
	}

	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		log.Print("gRPC graceful shutdown timed out; closing transports")
		server.Stop()
	}

	// 如果信号抢在 Serve 之前到达，Serve 可能报告服务器已经停止。
	if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}
```

顺序如下：

1. `Serve` 一直阻塞，所以放到 goroutine；`done` 有一个缓冲位，供它报告结束。
2. 如果是启动/监听失败，直接返回错误。收到停机信号时，HTTP `Shutdown` 先关监听、再等活跃普通请求；gRPC `GracefulStop` 开始排空。
3. 超时后 HTTP `Close`、gRPC `Stop` 强制关连接。辅助函数返回后，外层 `defer` 才关 Redis、MySQL 或 gRPC 客户端。强关是断开 transport，不是强制杀掉一个不理会 Context 的 Go goroutine。

**八股**：已经取消的信号 Context 不能直接给 `Shutdown`，那样没有排空预算。HTTP 这里另起带超时的 Context，gRPC 则用 Timer 给阻塞的 `GracefulStop` 限时。测试用 `cancel()` 触发真实监听器的排空逻辑，分别覆盖正常排空和 120ms 走强关；没有把 PowerShell 清理进程冒充成 OS 信号测试。

#### 4. 熔断器：拿到半开名额以后，所有退场路径都要归还

**前置**：BFF 的 `ArticleHandler` 持有一个共享的 `interactionBreaker`。半开不是「大家都去试一下」，而是只放行一个 RPC 探路；探路时其它请求照常降级。结构体、放行与回收规则如下：

```go
type interactionBreaker struct {
	mu         sync.Mutex
	generation uint64
	failures   int
	openUntil  time.Time
	probing    bool
}
```

```go
func (b *interactionBreaker) allow(now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.openUntil.IsZero() {
		if b.probing || now.Before(b.openUntil) {
			return 0, false
		}
		b.probing = true
	}
	return b.generation, true
}
```

```go
func (b *interactionBreaker) finish(generation uint64, result interactionOutcome, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}
	if b.probing {
		b.probing = false
		b.generation++
		switch result {
		case interactionHealthy:
			b.openUntil = time.Time{}
			b.failures = 0
		case interactionFailed:
			b.openUntil = now.Add(interactionCooldown)
		}
		return
	}

	switch result {
	case interactionHealthy:
		b.failures = 0
	case interactionFailed:
		b.failures++
		if b.failures >= interactionThreshold {
			b.openUntil = now.Add(interactionCooldown)
			b.generation++
		}
	}
}
```

旧版只在函数正常走到底时调用 `finish`：

```go
func (h *ArticleHandler) queryInteraction(parent context.Context, articleID, uid int64) (*interactivev1.GetResponse, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	generation, allowed := h.breaker.allow(time.Now())
	if !allowed {
		return nil, errInteractionCircuitOpen
	}

	ctx, cancel := context.WithTimeout(parent, interactionTimeout)
	defer cancel()
	resp, err := h.intrSvc.Get(ctx, &interactivev1.GetRequest{ArticleId: articleID, Uid: uid})

	outcome := interactionIgnored
	if parent.Err() == nil {
		switch status.Code(err) {
		case codes.OK:
			outcome = interactionHealthy
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
			outcome = interactionFailed
		}
	}
	h.breaker.finish(generation, outcome, time.Now())
	return resp, err
}
```

如果 RPC 调用 panic，函数跑不到末尾。只要外层恢复了 panic、进程继续活着，`probing` 仍为 true，以后 `allow` 就一直拒绝。最终版把回收登记在**通过 allow 之后、调用 RPC 之前**。

```go
func (h *ArticleHandler) queryInteraction(parent context.Context, articleID, uid int64) (*interactivev1.GetResponse, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	generation, allowed := h.breaker.allow(time.Now())
	if !allowed {
		return nil, errInteractionCircuitOpen
	}

	// 即使 RPC 调用 panic，半开探测名额也要归还；panic 继续向上传递。
	outcome := interactionIgnored
	defer func() { h.breaker.finish(generation, outcome, time.Now()) }()

	ctx, cancel := context.WithTimeout(parent, interactionTimeout)
	defer cancel()
	resp, err := h.intrSvc.Get(ctx, &interactivev1.GetRequest{ArticleId: articleID, Uid: uid})

	if parent.Err() == nil {
		switch status.Code(err) {
		case codes.OK:
			outcome = interactionHealthy
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
			outcome = interactionFailed
		}
	}
	return resp, err
}
```

`outcome` 初始为 `interactionIgnored`，有正常返回后才分类。假如出现 panic，defer 把名额还回去，但不把这次算成功/失败，也不吞 panic。用闭包包住 `finish` 很重要：直接写 `defer h.breaker.finish(generation, outcome, time.Now())` 会在登记 defer 时就求值，抓到的总是初始 outcome 与登记时刻。

**八股**：`defer` 清理和 `recover` 是两回事；`recover` 只能捕获同一 goroutine 的 panic。Gin 的 Recovery 捕不到 `errgroup.Go` 里未恢复的 panic；本改动不承诺进程从任意 panic 中自愈。回归测试在调用方同一个 goroutine 恢复注入的 panic，因此能直接证明下一次探测有没有被永久挡住。

最后把两条未找到文案（详情 GET、设置点赞 POST）改成「文章不存在」，HTTP 仍然 404，业务码仍然 5，接口形状不变。

#### 5. 验证怎么读

- 真实 MySQL：持有 4 个连接，第 5 个借连接等到自己的 deadline；归还后实际只留 2 个空闲连接。
- 真实 loopback HTTP/gRPC：四种组合（两种协议 × 正常排空/超时强关）全部通过。正常排空时「关监听」不等于「杀掉已受理请求」。
- 真实三进程：BFF、Article、Interactive 均用自定义端口，一次带 JWT 的 GET 返回正文和互动；缺失详情、缺失点赞均为 404 / Code 5 /「文章不存在」。
- 同一条半开回归测试：baseline 和回滚副本都报 `interaction query circuit open`；修改版的下一次探测成功。

[复现脚本](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/Verify-Engineering.ps1) · [完整日志](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/integration.log) · [精确命令和回滚证据](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/VERIFICATION.txt)

### 第 20 节 · 正文少查 MySQL，坏消息不堵住 Kafka

这两个改动不是同一种「降级」：**正文 Redis 是可丢的副本**，失败可以去 MySQL；**Kafka DLQ 是坏消息的交接凭据**，失败不能跳过消息。

```text
GET /articles/pub/42 → BFF → Article gRPC → ArticleService
                                                │
                              ┌──── 正文仓库 ────┴───────────────────────┐
                              │ Redis HIT → 正文                         │
                              │ MISS / 故障 → 同 ID 合并 → MySQL → 回填 │
                              └───────────────────────────────────────────┘
                                                │ 正文成功才尝试发阅读事件
                                                ▼
                                    Kafka webook.article.read
                                     ├─ 有效 → MySQL 事务 → Mark
                                     └─ 坏数据 → DLQ broker ACK → Mark
                                           任一交接失败 → 不 Mark
```

#### 1. 先找正文从哪里进入 MySQL

`ArticleRepository` 是接口，不决定用 Redis 还是 MySQL；`ArticleService` 只在成功取正文之后尝试发布阅读事件。

```go
type ArticleRepository interface {
	GetPubById(ctx context.Context, id int64) (Article, error)
}
```

```go
type ArticleService struct {
	repo   ArticleRepository
	events ReadEventPublisher
}
```

```go
func NewArticleService(repo ArticleRepository, events ReadEventPublisher) *ArticleService {
	return &ArticleService{repo: repo, events: events}
}
```

```go
func (s *ArticleService) GetPubById(ctx context.Context, id, uid int64) (Article, error) {
	article, err := s.repo.GetPubById(ctx, id)
	if err != nil {
		return Article{}, err
	}
	if s.events != nil && uid > 0 {
		event, err := NewReadEvent(id, uid)
		if err != nil {
			log.Printf("create read event article=%d: %v", id, err)
		} else if err := s.events.PublishRead(ctx, event); err != nil {
			log.Printf("enqueue read event article=%d: %v", id, err)
		}
	}
	return article, nil
}
```

旧版 `runArticleServer` 直接传 `NewMySQLArticleRepository(db)`。对应函数完整如下，**它在最终版没被重写**：

```go
func (r *MySQLArticleRepository) GetPubById(ctx context.Context, id int64) (Article, error) {
	const query = `SELECT id, title, content FROM published_articles WHERE id = ?`

	var article Article
	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&article.ID, &article.Title, &article.Content,
	)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// 把数据库的“没查到行”翻译成业务层认识的错误。
		return Article{}, ErrArticleNotFound
	case err != nil:
		return Article{}, fmt.Errorf("query published article %d: %w", id, err)
	default:
		return article, nil
	}
}
```

所以旧版本每次进入文章服务都走一次 SQL；如果把缓存塞进 `ArticleService.GetPubById` 再对缓存命中提前 return，很容易漏掉后面的阅读事件。选择在下面的**仓库层包装**，让业务逻辑不关心数据从哪里读出来。

#### 2. 先理解 Cache-Aside，再理解为什么还要 Singleflight

`CachedArticleRepository` 实现同一个接口；它拿到一个真实 MySQL 仓库（`source`）和一个已配置的 Redis 客户端。`loads` 是每个 Article 进程自己的请求合并器，不是跨进程的锁。

```go
type CachedArticleRepository struct {
	source ArticleRepository
	redis  *redis.Client
	loads  singleflight.Group
}
```

```go
func NewCachedArticleRepository(source ArticleRepository, client *redis.Client) *CachedArticleRepository {
	return &CachedArticleRepository{source: source, redis: client}
}
```

```go
func articleCacheKey(id int64) string {
	return fmt.Sprintf("webook:article:published:v1:%d", id)
}
```

```go
func (r *CachedArticleRepository) lookup(ctx context.Context, key string, id int64) (Article, error) {
	ctx, cancel := context.WithTimeout(ctx, articleCacheOpTimeout)
	defer cancel()

	raw, err := r.redis.Get(ctx, key).Bytes()
	if err != nil {
		return Article{}, err
	}
	var article Article
	if err := json.Unmarshal(raw, &article); err != nil {
		return Article{}, err
	}
	if article.ID != id {
		return Article{}, errors.New("cached article ID mismatch")
	}
	return article, nil
}
```

先只想一个请求：`lookup` 读 Redis，命中就返回；缺 key（`redis.Nil`）、Redis 异常或缓存值有问题，改查事实源 MySQL；查成功才回填，缓存写失败不影响正文。

再想 32 个同 ID 请求：只靠 Cache-Aside，它们可能都在第一次回填之前 miss。加入 `DoChan(key, func...)` 后，同一进程、同一 ID 共享正在执行的加载。真正负责加载的 goroutine 二次确认**正常 miss**的 Redis 键，是因为上一批也可能刚写完。Redis 明确已经异常时略过二次读，避免再耗一轮 Redis 预算。最终函数：

```go
func (r *CachedArticleRepository) GetPubById(ctx context.Context, id int64) (Article, error) {
	if err := ctx.Err(); err != nil {
		return Article{}, err
	}
	key := articleCacheKey(id)
	article, cacheErr := r.lookup(ctx, key, id)
	if cacheErr == nil {
		return article, nil
	}
	if err := ctx.Err(); err != nil {
		return Article{}, err
	}

	result := r.loads.DoChan(key, func() (any, error) {
		// 合并的是一次加载，不是所有请求的生命周期。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), articleLoadTimeout)
		defer cancel()

		// 另一批请求可能在首次 miss 和本次取到加载权之间已经填完缓存。
		if errors.Is(cacheErr, redis.Nil) {
			if article, err := r.lookup(loadCtx, key, id); err == nil {
				return article, nil
			}
		}
		article, err := r.source.GetPubById(loadCtx, id)
		if err != nil {
			return Article{}, err
		}
		if raw, err := json.Marshal(article); err == nil {
			writeCtx, stop := context.WithTimeout(loadCtx, articleCacheOpTimeout)
			defer stop()
			// TTL 稍微错开；回填失败不改变已经拿到的正文。
			ttl := articleCacheTTL + time.Duration(uint64(id)%30)*time.Second
			_ = r.redis.Set(writeCtx, key, raw, ttl).Err()
		}
		return article, nil
	})

	select {
	case <-ctx.Done():
		return Article{}, ctx.Err()
	case shared := <-result:
		if err := ctx.Err(); err != nil {
			return Article{}, err
		}
		if shared.Err != nil {
			return Article{}, shared.Err
		}
		return shared.Val.(Article), nil
	}
}
```

- 每次 Redis 操作有 60ms 预算，共享加载有 1s 预算，且调用方仍受原请求的 Context 约束。这里不是承诺端到端固定 60ms。
- `WithoutCancel(ctx)` 继承 Context 的值，但不继承原请求的取消和截止时间；马上套一个新超时。A 请求先到又被取消，B 还可以继续等共享结果。A 不用跟 B 一起等，`select` 直接返回自己的取消错误。
- TTL 是 2 分钟再加按文章 ID 错开的 0–29 秒。例如 ID 42 是 132 秒。没查到或 MySQL 报错都不会缓存。
- `shared.Val.(Article)` 是类型断言：这个组只有此处使用，加载闭包成功只返回 Article。

失效函数只有下面这一件事：

```go
func (r *CachedArticleRepository) Invalidate(ctx context.Context, id int64) error {
	ctx, cancel := context.WithTimeout(ctx, articleCacheOpTimeout)
	defer cancel()
	return r.redis.Del(ctx, articleCacheKey(id)).Err()
}
```

未来若加入更新正文，写路径应**先提交 MySQL，再删 Redis**。这个项目还没有正文更新 HTTP 入口，实测是直接更新真实 MySQL 后手动调用该函数；SQL 手工改了并不会自动删缓存。并发下也仍有「旧查询晚回填」的窗口，TTL 给出老缓存的存活预算，不等于强一致。

##### 2.1 用三个请求走一遍：A 先退出，B 为什么还能拿到正文？

假设 Redis 里没有文章 42，A、B、C 几乎同时访问同一个 Article 进程：

| 时刻 | 请求 A | 请求 B、C | MySQL |
|---|---|---|---|
| A 先遇到缓存 miss | 用文章 42 的 key 调用 `DoChan`，登记一次共享加载 | 还没加入 | 共享加载准备查库 |
| B、C 也 miss | 等结果 | 用同一个 key 调用 `DoChan`，加入还没完成的加载，各自等结果 | 不是再加两次 SQL |
| A 的客户端提前关闭 | A 的 `ctx.Done()` 就绪，自己的等待结束 | B、C 的 Context 没取消，继续等 | 共享加载自己的 Context 仍然有效 |
| 查询成功 | 不再等，也收不到正文响应 | B、C 各自拿到完整的文章 42 | 这批只执行一次正文查询 |

回头对照完整函数，**关键是有两套时钟**：

1. 外层的 `ctx` 属于这一个请求。函数末尾的 `select` 等「这个请求取消」或「共享结果到了」；A 超时只意味着 A 不等了。
2. `loadCtx` 属于共享加载。回调里用 `context.WithoutCancel(ctx)` 保留请求值，但去掉 A 的取消与截止时间，再用 `WithTimeout(..., articleLoadTimeout)` 给共享加载独立的 **1 秒上限**。如果直接拿 A 的原始 Context 查库，A 一取消，B、C 共享到的也可能是 `context canceled`。

**别混淆：**合并的是那一段**正在进行的加载**，不是把三个 HTTP 请求变成一个请求，也不是把文章永久存在 Singleflight 里。不同文章是不同 key；不同 Article 进程各有自己的 `Group`；上一次加载已结束又碰到 miss，会重新加载。以后命中 Redis，是 Redis 在缓存，不是 Singleflight 在缓存。这里用 A/B/C 解释代码行为；本节原始验收实测的是 32 路并发回源次数，不是这条取消时序。[Go singleflight 文档](https://pkg.go.dev/golang.org/x/sync/singleflight)

#### 3. 追到真实装配：究竟传了哪个仓库？

```go
func runArticleServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return fmt.Errorf("set WEBOOK_MYSQL_DSN before starting the article server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	var repo ArticleRepository = NewMySQLArticleRepository(db)
	if addr := os.Getenv("WEBOOK_REDIS_ADDR"); addr != "" {
		cache := redis.NewClient(&redis.Options{
			Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1,
		})
		defer cache.Close()
		repo = NewCachedArticleRepository(repo, cache)
	}
	var events ReadEventPublisher
	if addrs := os.Getenv("WEBOOK_KAFKA_BROKERS"); addrs != "" {
		publisher, err := newKafkaReadPublisher(strings.Split(addrs, ","))
		if err != nil {
			return err
		}
		defer publisher.producer.Close()
		events = publisher
	}
	svc := NewArticleService(repo, events)
	handler := &ArticleRPCServer{svc: svc}
	server := grpc.NewServer()
	articlev1.RegisterArticleServiceServer(server, handler)

	listener, err := net.Listen("tcp", envAddress("WEBOOK_ARTICLE_LISTEN_ADDR", articleRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
```

最重要的是 `var repo ArticleRepository = NewMySQLArticleRepository(db)`。最初接口里存的是 MySQL 仓库；若 Article 进程配置 `WEBOOK_REDIS_ADDR`，把它传给缓存仓库，再让接口装缓存仓库。接口没有「自动选实现」：

```text
配置了 Redis：svc.repo = CachedArticleRepository → source = MySQLArticleRepository
未配置 Redis：svc.repo = MySQLArticleRepository
```

这里的 Redis 回源只针对 **Article 正文缓存**。BFF 的 JWT 会话撤销检查另有 Redis 依赖；如果两者连同一个 Redis 并整体宕机，受保护的 HTTP 请求可能在认证中间件就返回 503，不一定能走到正文仓库。实验模拟的是正文缓存 Redis 不响应。

**八股**：Cache-Aside 管「读缓存或回源」；Singleflight 管「同一个 key 的并发击穿」；TTL 错开不是热点单 key 的锁，Singleflight 也不是跨实例防击穿。本版没有负缓存、跨实例合并或全量 Redis 故障时的 MySQL 保护能力结论。缓存命中不改变每次成功正文调用尝试发布阅读事件这件事。

#### 4. Kafka：先识别两类失败，再决定谁接管

##### 4.1 先别看代码：DLQ 到底是什么？

DLQ 是 **Dead Letter Queue（死信队列）**。这里别把“死信”理解成永久丢弃，而要理解成**主流程处理不了、先单独保存以便排查的消息**。在 WeBook 里它就是另一个普通 Kafka Topic：源是 `webook.article.read`，死信是 `webook.article.read.dlq`。Kafka 不认识 WeBook 的事件格式，不会替这个 Go 消费者自动分流；是 `ReadCounter.ConsumeClaim` 收到消息后判断，再让 `KafkaReadDLQ.Publish` 把副本写过去。原记录不会因为转入 DLQ 就从源 Topic 删除；源消费组处理完后提交进度，之后正常情况下不会再从那条重读。

假设源 Topic **同一个分区**里只有两条：offset 0 是坏字节，offset 1 是正常阅读。你有三个选择：

| offset 0 怎么处理 | offset 1 会怎样 | 代价 |
|---|---|---|
| 一直重试 offset 0 | 同分区后面的正常阅读继续等 | 如果是坏 JSON，重试多少次都不会把原字节变好 |
| 直接 `MarkMessage` | 后续可继续 | 没有单独的错误记录，消费组可能提交越过坏消息；事后不好定位 |
| **先把原消息和错误原因写进 DLQ，等 broker ACK，再 Mark** | 后续可以照常处理 | 要准备 DLQ Topic，并能处理交接失败和重复死信 |

**ACK 与 offset 是两回事。** DLQ 的 ACK 是 Kafka 对「这条死信已被接收」的回复，不是源消费组提交 offset 的回复。假如 DLQ 一直发不进去，当前实现返回错误、不给源消息 Mark，也不接着处理这次 claim 中后面的消息。否则，如果后面的 offset 被标记并提交，源进度可能越过那条没有留档的坏消息。已提交的 offset 指向重启后要读的下一条。[Kafka Consumer：读取位置与已提交位置](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

##### 4.2 什么才算“死信”？失败之后怎么找回来？

- **数据本身有问题**：比如坏 JSON、无效 `event_id`。同一输入重复处理还是不合法，WeBook 才把它交给 DLQ。
- **处理没成功，不代表数据坏了**：比如 MySQL 超时，或者消息格式正确但对应计数行不存在。当前实现让事务回滚、不 Mark、不发 DLQ，保留从这一条重试的机会。这里没有额外加“重试 N 次就进 DLQ”的策略。
- **死信里留下排查线索**：源 Topic、分区、offset、失败原因和原始字节。原始字节不一定是合法 UTF-8；本项目用 JSON 序列化 `[]byte`，所以实测的十六进制 `ff7b` 在线路 JSON 中是 Base64 字符串 `/3s=`，读回仍是 `ff7b`。定位时看**源** `topic/partition/offset`，不要拿 DLQ 自己的 offset 当源 offset。
- **排查、修复、再决定是否重放**：例如先看为什么生产了坏 JSON，再确认能不能重建一条可信的阅读事件，确认后才重新投递；别把原坏字节直接塞回去，否则还会进 DLQ。可恢复且本来有稳定 `event_id` 的业务事件，应尽量沿用该 ID，避免把同一阅读当成新事件。本项目没有自动重放；线上应明确谁处理、何时告警、保留多久。
- **有一个重复窗口**：DLQ 发成功以后，源 offset 提交前如果挂了，重启可能再次发出同一条死信。可以用源 `topic/partition/offset` 给排障或重放工具去重；把这个组合设为 Kafka key 不会自动消灭重复。

##### 4.3 回到代码：旧版为什么堵，最终版改在哪里？

旧版完整消费函数：

```go
func (c *ReadCounter) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		var event ReadEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			return fmt.Errorf("decode read event: %w", err)
		}
		_, idErr := hex.DecodeString(event.EventID)
		if len(event.EventID) != 32 || idErr != nil || event.ArticleID <= 0 || event.UID <= 0 {
			return errors.New("read event has invalid IDs")
		}
		if err := c.applyRead(session.Context(), event); err != nil {
			log.Printf("read counter offset=%d: %v", message.Offset, err)
			return err
		}
		session.MarkMessage(message, "")
	}
	return nil
}
```

一条坏 JSON 在 offset=0，正常事件在 offset=1。旧版一解码出错就 return；offset 0 没有被标记、下次又从它处理，后面的好消息被挡住。反过来，直接把坏消息 Mark 掉等于不留交接记录。

先把解析/校验提成一个完整函数。这里仅把 JSON 格式错误、或不符合事件 ID / 正数 ID 约定的消息判作坏数据。合法格式但 SQL 失败走另一条路。

```go
func decodeReadEvent(raw []byte) (ReadEvent, error) {
	var event ReadEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return ReadEvent{}, fmt.Errorf("decode read event: %w", err)
	}
	_, idErr := hex.DecodeString(event.EventID)
	if len(event.EventID) != 32 || idErr != nil || event.ArticleID <= 0 || event.UID <= 0 {
		return ReadEvent{}, errors.New("read event has invalid IDs")
	}
	return event, nil
}
```

下面是 DLQ 发信的前置：`ReadDeadLetter` 保存原始 topic、partition、offset、原始字节、失败原因；`ReadDeadLetterSink` 表示交接需要的最小接口。用同步 producer，把源位置作为 key，并等 broker ACK。项目沿用 `readKafkaConfig` 的 `RequiredAcks = sarama.WaitForAll`。

```go
type ReadDeadLetter struct {
	Topic     string `json:"source_topic"`
	Partition int32  `json:"source_partition"`
	Offset    int64  `json:"source_offset"`
	Reason    string `json:"reason"`
	Value     []byte `json:"source_value"`
}
```

```go
type ReadDeadLetterSink interface {
	Publish(ReadDeadLetter) error
}
```

```go
type KafkaReadDLQ struct {
	producer sarama.SyncProducer
}
```

```go
func newKafkaReadDLQ(brokers []string) (*KafkaReadDLQ, error) {
	cfg := readKafkaConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Timeout = 2 * time.Second
	cfg.Producer.Retry.Max = 1
	cfg.Metadata.Retry.Max = 1
	cfg.Net.DialTimeout = 2 * time.Second
	cfg.Net.ReadTimeout = 3 * time.Second
	cfg.Net.WriteTimeout = 2 * time.Second
	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, err
	}
	return &KafkaReadDLQ{producer: producer}, nil
}
```

```go
func (d *KafkaReadDLQ) Publish(letter ReadDeadLetter) error {
	raw, err := json.Marshal(letter)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s/%d/%d", letter.Topic, letter.Partition, letter.Offset)
	// 等待 broker ACK；只把消息交给本地 producer 不够。
	_, _, err = d.producer.SendMessage(&sarama.ProducerMessage{
		Topic: readDLQTopic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(raw),
	})
	return err
}
```

现在才看最终消费分岔：

```go
type ReadCounter struct {
	db  *sql.DB
	dlq ReadDeadLetterSink
}
```

```go
func (c *ReadCounter) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		if err := session.Context().Err(); err != nil {
			return err
		}
		event, err := decodeReadEvent(message.Value)
		switch {
		case err != nil:
			if c.dlq == nil {
				return err
			}
			letter := ReadDeadLetter{
				Topic: message.Topic, Partition: message.Partition, Offset: message.Offset,
				Reason: err.Error(), Value: message.Value,
			}
			if err := c.dlq.Publish(letter); err != nil {
				log.Printf("read DLQ %s/%d/%d: %v", message.Topic, message.Partition, message.Offset, err)
				return fmt.Errorf("publish read dead letter: %w", err)
			}
			log.Printf("read DLQ acknowledged %s/%d/%d: %s", message.Topic, message.Partition, message.Offset, letter.Reason)
		default:
			if err := c.applyRead(session.Context(), event); err != nil {
				log.Printf("read counter offset=%d: %v", message.Offset, err)
				return err
			}
		}
		// 要么毒丸已进入 DLQ，要么有效事件已成功应用。两者都不能提前标记。
		session.MarkMessage(message, "")
	}
	return nil
}
```

正常消息的数据库逻辑仍是第 15 课的版本：同一个事务插去重记录、加计数，有重复就不加；SQL 执行失败则不 Mark。

```go
func (c *ReadCounter) applyRead(ctx context.Context, event ReadEvent) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, "INSERT INTO processed_read_events (event_id) VALUES (?)", event.EventID)
	var dbErr *mysql.MySQLError
	if errors.As(err, &dbErr) && dbErr.Number == 1062 {
		return nil // 这条事件已提交过；本次不再加计数。
	}
	if err != nil {
		return fmt.Errorf("record read event: %w", err)
	}

	res, err := tx.ExecContext(ctx,
		"UPDATE article_read_counts SET read_count = read_count + 1 WHERE article_id = ?", event.ArticleID)
	if err != nil {
		return fmt.Errorf("increment read count: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("missing read counter for article %d", event.ArticleID)
	}
	return tx.Commit()
}
```

真实入口这样把同步 DLQ producer 注入给 `ReadCounter`：

```go
func runReadCounter() error {
	dsn, addr := os.Getenv("WEBOOK_MYSQL_DSN"), os.Getenv("WEBOOK_KAFKA_BROKERS")
	if dsn == "" || addr == "" {
		return errors.New("set WEBOOK_MYSQL_DSN and WEBOOK_KAFKA_BROKERS before starting read-counter")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	brokers := strings.Split(addr, ",")
	dlq, err := newKafkaReadDLQ(brokers)
	if err != nil {
		return err
	}
	defer dlq.producer.Close()
	group, err := sarama.NewConsumerGroup(brokers, readGroup, readKafkaConfig())
	if err != nil {
		return err
	}
	defer group.Close()

	ctx, stop := shutdownSignal()
	defer stop()
	handler := &ReadCounter{db: db, dlq: dlq}
	for ctx.Err() == nil {
		if err := group.Consume(ctx, []string{readTopic}, handler); err != nil {
			return err
		}
	}
	return nil
}
```

生产需要预建 `webook.article.read.dlq`、为消费者的 producer 配写权限，按实际消息大小和保留时间配置；原始消息变成 JSON 后大小会增加。DLQ 读取与人工修复重放应另行管理，本版不自动重放。

**八股**：`MarkMessage` 只是本地标记「下一条该读哪里」；broker 提交发生在后面。源消息 offset 1 完成后，消费组记录的是 2，不是 1。DLQ ACK 后、源 offset 提交前如果崩溃，毒丸可能再次写入 DLQ；key 可以用于下游去重，但 Kafka 不会仅因 key 一样就禁止重复。这和上次「MySQL 已提交、源 offset 未提交」是同一种跨系统空窗，不是 exactly-once。

#### 5. 实测，用两组数字验证两条边界

**真实 Redis 8.4.7 + MySQL 8.4.13**：同 ID、同一批 32 个并发请求，直接仓库 32 次 MySQL 查询，空缓存版 1 次，紧接着再读新增 0 次；失效后读到新正文、Redis TCP 接上不回包仍能回源。为了控制请求重叠，验证给仓库加了固定的试验延迟，所以这是实际 SQL 查询次数对照，不是延迟或吞吐压测。

**真实 Kafka 3.9.1 + MySQL 8.4.13**：

| 测试点 | broker 消费组已提交的 offset | MySQL / DLQ 结果 |
|---|---:|---|
| DLQ 未创建，source offset 0 是坏字节 | -1（无提交） | 阅读计数 0，offset 1 正常事件没有被越过 |
| 建好 DLQ，同组接着消费 | 2 | DLQ 中取回原字节 `ff7b`，正常事件计数 1 |
| offset 2 是合法 JSON，但没有对应 MySQL 计数行 | 2 | 事务回滚，去重记录 0；DLQ 仍只有 1 条 |

点赞热点写入、Kafka 批处理/去重表保留策略、热榜分布式调度都不由本次改动解决。

[复现脚本](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/Verify-Engineering.ps1) · [完整日志](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/integration.log) · [变更 diff](D:/Desktop/work/WeBook-rebuild-login/lesson19-20-evidence/CHANGES.diff)

### 第 21 节 · 从邮箱和密码到已登录的文章请求

第 05 节解决的是“拿到 JWT 后怎么认出用户”，第 06 节解决的是“怎么让某一次登录失效”。但一直有个缺口：一个刚装好客户端的人，凭什么能获得属于自己的 JWT？以前只有测试程序知道要给 UID 7 签令牌；现在 UID 来自 MySQL，密码验证在 User 进程完成。

#### 1. 先跑起来，再观察调用链

**已有第 20 节数据库的同学：**停旧版写入，备份后在对应库执行 [migrations/021_users.sql](D:/Desktop/work/WeBook-rebuild-login/migrations/021_users.sql)。它仅建账号表，并根据已有用户、点赞关系和当前自增值调整下一个 ID；不要在旧库重新执行全量初始化脚本。**新空库：**只执行 [schema.sql](D:/Desktop/work/WeBook-rebuild-login/schema.sql)。没有脚本会在启动 BFF 时自动改表。

- 按原方式提供 MySQL 与 Redis。User、Article 和 Interactive 各在独立终端设置 `WEBOOK_MYSQL_DSN`，在项目根目录分别执行 `go run . user`、`go run . article`、`go run . interactive`。
- 第四个终端为 BFF 配好 `WEBOOK_REDIS_ADDR`、至少 32 字节的随机 `WEBOOK_JWT_SECRET`，再执行 `go run . bff`。BFF 不需要数据库连接串。User 监听和 BFF 的拨号目标分别由 `WEBOOK_USER_LISTEN_ADDR`、`WEBOOK_USER_RPC_ADDR` 控制，二者默认都是 `127.0.0.1:19092`。
- 只试注册和登录可以不启动文章与互动；要验证完整链路请启动四个角色。Kafka 不参与身份校验。默认是本机开发网络，HTTP 与内部 gRPC 未加密；本例不作为公网部署配置。保留的 `dev-token` 仅用于已有练习脚本。

PowerShell 7 示例（新邮箱第一次才调用 signup；再次使用同一邮箱时跳过注册）：

```powershell
$base = 'http://127.0.0.1:18080'
$payload = @{
    email = Read-Host '邮箱'
    password = Read-Host '密码' -MaskInput
} | ConvertTo-Json -Compress
$argsJson = @{ Method='Post'; ContentType='application/json; charset=utf-8'; Body=$payload }
Invoke-RestMethod "$base/users/signup" @argsJson
$login = Invoke-RestMethod "$base/users/login" @argsJson
$headers = @{ Authorization="Bearer $($login.data.token)" }
Invoke-RestMethod "$base/articles/pub/42" -Headers $headers
Invoke-RestMethod "$base/users/logout" -Method Post -Headers $headers
# 同一令牌再读正文，预期 401
(Invoke-WebRequest "$base/articles/pub/42" -Headers $headers -SkipHttpErrorCheck).StatusCode
```

| 请求 | 成功 | 错误分支 |
|---|---|---|
| POST /users/signup | 201，data.uid | 参数错误 400、重复邮箱 409 |
| POST /users/login | 200，data.uid / token / expires_in（900 秒） | 参数错误 400、邮箱不存在或密码错误 401、用户服务不可用 503 |
| GET /articles/pub/42 | 200，正文与可选互动 | 未登录、已退出或令牌过期 401；撤销记录查询失败 503 |
| POST /users/logout | 204，无响应体 | 仅撤销当前会话；其他已登录设备照常使用 |

#### 2. 启动时先装配，运行时才传账号

```text
注册 / 登录 HTTP → BFF 的 UserHandler
                         │ Credentials{email,password}
                         ▼
                   UserServiceClient ── gRPC ──→ UserRPCServer
                                                        ↓
                                                   UserService
                                                        ↓
                                                MySQLUserRepository
                         ←────── Identity{uid} ──────────┘
登录成功 → BFF 签发 JWT → 之后的请求只验 JWT 和 Redis 撤销记录
```

这里有两个名字很像的对象：`userv1.UserServiceClient` 是根据下面的约定生成的**跨进程客户端**；`UserService` 才是我们自己写的业务对象。它们不共享指针。User 的服务入口把接到的邮箱和密码交给本地业务函数；成功只传回 UID，哈希不会离开 User。

```proto
syntax = "proto3";

package user.v1;

option go_package = "webook-rebuild/api/userv1;userv1";

service UserService {
  rpc Signup(Credentials) returns (Identity);
  rpc Login(Credentials) returns (Identity);
}

// 客户端只能交账号和密码，不能指定登录成哪个 UID。
message Credentials {
  string email = 1;
  string password = 2;
}

// 只返回已核实的身份。密码哈希留在 User 内，签发令牌留在 BFF。
message Identity {
  int64 uid = 1;
}
```

```go
package main

import (
	"context"
	"errors"
	"net"
	"os"

	"webook-rebuild/api/userv1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UserRPCServer struct {
	userv1.UnimplementedUserServiceServer
	svc *UserService
}

func (s *UserRPCServer) Signup(ctx context.Context, req *userv1.Credentials) (*userv1.Identity, error) {
	uid, err := s.svc.Signup(ctx, req.GetEmail(), req.GetPassword())
	return accountResult(uid, err)
}

func (s *UserRPCServer) Login(ctx context.Context, req *userv1.Credentials) (*userv1.Identity, error) {
	uid, err := s.svc.Login(ctx, req.GetEmail(), req.GetPassword())
	return accountResult(uid, err)
}

func accountResult(uid int64, err error) (*userv1.Identity, error) {
	switch {
	case errors.Is(err, errInvalidCredentials):
		return nil, status.Error(codes.InvalidArgument, "invalid credentials format")
	case errors.Is(err, errEmailTaken):
		return nil, status.Error(codes.AlreadyExists, "email already registered")
	case errors.Is(err, errLoginFailed):
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return nil, status.FromContextError(err).Err()
	case err != nil || uid <= 0:
		// 不把请求内容、数据库报错或密码哈希带到 RPC 响应中。
		return nil, status.Error(codes.Internal, "user service failure")
	default:
		return &userv1.Identity{Uid: uid}, nil
	}
}

func runUserServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return errors.New("set WEBOOK_MYSQL_DSN before starting the user server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	repo := &MySQLUserRepository{db: db}
	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, &UserRPCServer{svc: &UserService{repo: repo}})
	listener, err := net.Listen("tcp", envAddress("WEBOOK_USER_LISTEN_ADDR", userRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
```

BFF 里负责连 User 的对象在启动时就已创建。下面是第 19 节 `runBFF` 的最终版本和新路由，**不是让你把两个版本都写进项目**。注册、登录必须公开；退出、正文和点赞才需要 `RequireLogin`。

```go
func runBFF() error {
	key, err := readJWTKey()
	if err != nil {
		return err
	}
	redisAddr := os.Getenv("WEBOOK_REDIS_ADDR")
	if redisAddr == "" {
		return fmt.Errorf("set WEBOOK_REDIS_ADDR before starting the BFF")
	}
	redisClient := redis.NewClient(&redis.Options{
		Addr:                  redisAddr,
		ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()

	sessions := NewRedisSessions(redisClient)
	auth := NewJWTAuth(key, sessions)

	cc, err := grpc.NewClient(envAddress("WEBOOK_ARTICLE_RPC_ADDR", articleRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer cc.Close()

	client := articlev1.NewArticleServiceClient(cc)

	intrCC, err := grpc.NewClient(envAddress("WEBOOK_INTERACTIVE_RPC_ADDR", interactiveRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer intrCC.Close()

	intrClient := interactivev1.NewInteractiveServiceClient(intrCC)
	rankCache := NewRankingCache(redisClient)
	rankHandler := NewRankingHandler(rankCache)
	userCC, err := grpc.NewClient(envAddress("WEBOOK_USER_RPC_ADDR", userRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer userCC.Close()
	users := userv1.NewUserServiceClient(userCC)
	server := newRouter(client, intrClient, auth, rankHandler, users)
	listener, err := net.Listen("tcp", envAddress("WEBOOK_HTTP_ADDR", "127.0.0.1:18080"))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveHTTP(ctx, listener, &http.Server{Handler: server, ReadHeaderTimeout: 5 * time.Second}, shutdownGrace)
}
```

```go
func newRouter(client articlev1.ArticleServiceClient, intrClient interactivev1.InteractiveServiceClient, auth *JWTAuth, rankHandler *RankingHandler, users userv1.UserServiceClient) *gin.Engine {
	h := NewArticleHandler(client, intrClient)

	server := gin.Default()
	articles := server.Group("/articles")
	articles.GET("/ranking", rankHandler.Get)
	pub := articles.Group("/pub")
	pub.GET("/:id", auth.RequireLogin, h.PubDetail)
	pub.POST("/like", auth.RequireLogin, h.Like)
	account := &UserHandler{users: users, auth: auth}
	server.POST("/users/signup", account.Signup)
	server.POST("/users/login", account.Login)
	server.POST("/users/logout", auth.RequireLogin, auth.Logout)
	return server
}
```

#### 3. 没有账号时，先走注册

邮箱去掉两端空白符并转小写，按单个 ASCII 邮箱处理。密码不做 trim、不改大小写；注册时至少 8 个字符，非全空白，最长 72 **字节**。用户只交账号和密码，UID 由数据库生成。User 先对密码做 bcrypt 哈希，再把哈希交给仓库。看下面的顺序：调用 `Signup` 才走创建分支，调用 `Login` 则走已有记录的校验分支。

```go
package main

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/bcrypt"
)

var (
	errInvalidCredentials = errors.New("invalid email or password format")
	errLoginFailed        = errors.New("email or password incorrect")
)

type UserService struct {
	repo UserRepository
}

// 本项目把邮箱当作不区分大小写的账号，只接受单个 ASCII 邮箱，不接受显示名。
// 密码不 Trim、不转换大小写。bcrypt 的长度上限按字节计算。
func normalizeAccount(email, password string) (string, error) {
	email = strings.TrimSpace(email)
	if len(email) > 254 || len(password) == 0 || len(password) > 72 || !utf8.ValidString(password) {
		return "", errInvalidCredentials
	}
	for _, c := range email {
		if c <= ' ' || c >= 127 {
			return "", errInvalidCredentials
		}
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email {
		return "", errInvalidCredentials
	}
	return strings.ToLower(email), nil
}

func (s *UserService) Signup(ctx context.Context, email, password string) (int64, error) {
	email, err := normalizeAccount(email, password)
	if err != nil || utf8.RuneCountInString(password) < 8 || strings.TrimSpace(password) == "" {
		return 0, errInvalidCredentials
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return 0, err
	}
	return s.repo.Create(ctx, email, hash)
}

func (s *UserService) Login(ctx context.Context, email, password string) (int64, error) {
	email, err := normalizeAccount(email, password)
	if err != nil {
		return 0, err
	}
	uid, hash, err := s.repo.Lookup(ctx, email)
	if errors.Is(err, errUserMissing) {
		return 0, errLoginFailed
	}
	if err != nil {
		return 0, err
	}
	if err := bcrypt.CompareHashAndPassword(hash, []byte(password)); err != nil {
		if errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
			return 0, errLoginFailed
		}
		return 0, err
	}
	return uid, nil
}
```

仓库没有先做一次“有没有同名邮箱”的 SELECT。两个并发请求都可能先查出不存在，因此最终约束交给唯一索引；冲突由仓库转成业务错误，User RPC 转成 AlreadyExists，BFF 返回 409。

```go
package main

import (
	"context"
	"database/sql"
	"errors"

	"github.com/go-sql-driver/mysql"
)

var (
	errEmailTaken  = errors.New("email already registered")
	errUserMissing = errors.New("account not found")
)

type UserRepository interface {
	Create(ctx context.Context, email string, hash []byte) (int64, error)
	Lookup(ctx context.Context, email string) (int64, []byte, error)
}

type MySQLUserRepository struct {
	db *sql.DB
}

func (r *MySQLUserRepository) Create(ctx context.Context, email string, hash []byte) (int64, error) {
	// 直接 INSERT；两个并发注册只能有一个通过唯一索引。
	result, err := r.db.ExecContext(ctx, "INSERT INTO users (email, password_hash) VALUES (?, ?)", email, hash)
	if err != nil {
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) && dbErr.Number == 1062 {
			return 0, errEmailTaken
		}
		return 0, err
	}
	return result.LastInsertId()
}

func (r *MySQLUserRepository) Lookup(ctx context.Context, email string) (int64, []byte, error) {
	var uid int64
	var hash []byte
	err := r.db.QueryRowContext(ctx, "SELECT id, password_hash FROM users WHERE email = ?", email).Scan(&uid, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, errUserMissing
	}
	return uid, hash, err
}
```

**八股：**密码哈希不是可解密的密文。登录时用 bcrypt 对照库中的哈希校验候选密码，不能每次生成一个带新盐的哈希直接比较字符串。密码校验失败和查不到用户统一返回 401；数据库本身失败要单独报告，用户不必反复改密码。

#### 4. 回到 BFF：哪一行把身份变成一次会话？

`readCredentials` 从 HTTP 请求体读一份 JSON，最多 4 KiB。注册和登录都由 BFF 发起三秒超时的 RPC。只有登录分支在收到正数 UID 后调用 `h.auth.issueToken`。注意，传入的 UID 来自 User 服务的响应，而不是 HTTP 请求体。

```go
package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"webook-rebuild/api/userv1"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UserHandler struct {
	users userv1.UserServiceClient
	auth  *JWTAuth
}

type loginResponse struct {
	UID       int64  `json:"uid"`
	Token     string `json:"token"`
	ExpiresIn int64  `json:"expires_in"`
}

func readCredentials(ctx *gin.Context) (*userv1.Credentials, bool) {
	var input struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	// 只接受一份 JSON，且不接受用户提交 uid、ssid 等额外身份字段。
	body := http.MaxBytesReader(ctx.Writer, ctx.Request.Body, 4096)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		ctx.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "请提交包含 email 和 password 的 JSON"})
		return nil, false
	}
	return &userv1.Credentials{Email: input.Email, Password: input.Password}, true
}

func (h *UserHandler) Signup(ctx *gin.Context) {
	req, ok := readCredentials(ctx)
	if !ok {
		return
	}
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 3*time.Second)
	defer cancel()
	user, err := h.users.Signup(rpcCtx, req)
	if err != nil || user.GetUid() <= 0 {
		accountError(ctx, err)
		return
	}
	ctx.JSON(http.StatusCreated, Result{Data: gin.H{"uid": user.GetUid()}})
}

func (h *UserHandler) Login(ctx *gin.Context) {
	ctx.Header("Cache-Control", "no-store")
	req, ok := readCredentials(ctx)
	if !ok {
		return
	}
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 3*time.Second)
	defer cancel()
	user, err := h.users.Login(rpcCtx, req)
	if err != nil || user.GetUid() <= 0 {
		accountError(ctx, err)
		return
	}

	// 登录成功后签发独立会话；后续仍走 RequireLogin 和原有 Redis 退出逻辑。
	token, err := h.auth.issueToken(user.GetUid())
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, Result{Code: 15, Msg: "登录凭证签发失败"})
		return
	}
	ctx.JSON(http.StatusOK, Result{Data: loginResponse{
		UID: user.GetUid(), Token: token, ExpiresIn: int64(accessTokenTTL / time.Second),
	}})
}

func accountError(ctx *gin.Context, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		ctx.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "请检查邮箱和密码格式；注册密码至少 8 个字符，最多 72 字节"})
	case codes.AlreadyExists:
		ctx.JSON(http.StatusConflict, Result{Code: 12, Msg: "邮箱已注册"})
	case codes.Unauthenticated:
		ctx.JSON(http.StatusUnauthorized, Result{Code: 13, Msg: "邮箱或密码错误"})
	default:
		ctx.JSON(http.StatusServiceUnavailable, Result{Code: 14, Msg: "用户服务暂不可用"})
	}
}
```

```go
func (a *JWTAuth) issueToken(uid int64) (string, error) {
	if uid <= 0 {
		return "", errors.New("invalid account id")
	}
	var sid [16]byte
	if _, err := rand.Read(sid[:]); err != nil {
		return "", err
	}
	now := time.Now()
	claims := UserClaims{
		UID:  uid,
		SSID: hex.EncodeToString(sid[:]),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    tokenIssuer,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(accessTokenTTL)),
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.key)
}
```

**八股：UID 与 SSID 分别是谁？** UID 是账号编号，重复登录不变；SSID 是一次登录的随机会话编号。一个用户同时在 A、B 登录得到相同 UID、不同 SSID。退出 A 只是把 A 的 SSID 写入 Redis 撤销列表，TTL 用令牌剩余寿命。B 的 SSID 不在列表，原有登录继续有效。正常 HTTP 请求不会每次去 User 查密码。

#### 5. 自己复现实验

在根目录执行以下命令。脚本用独立临时数据目录、随机本地端口和新生成的测试账号，完成后关闭测试进程并删除临时数据。脚本仅用于测试，不会把测试账号留在你日常使用的库里。可用 `-MySqlBin` 和 `-RedisBin` 指向本机安装目录。

```powershell
go test -count=1 ./...
go test -race -count=1 ./...
pwsh -NoProfile -File lesson21-evidence/Verify-Login.ps1 -ProjectRoot . -RedisBin '../.webook-login-tools/redis/Redis-8.4.7-Windows-x64-msys2'
```

[四进程实验记录](D:/Desktop/work/WeBook-rebuild-login/lesson21-evidence/integration.log) · [验证脚本](D:/Desktop/work/WeBook-rebuild-login/lesson21-evidence/Verify-Login.ps1) · [本节变更与回滚说明](D:/Desktop/work/WeBook-rebuild-login/lesson21-evidence/VERIFICATION.txt)


### 第 22 节 · Kafka 离线时，文章成功返回的阅读事件存在哪儿？

**上一节的缺口。** Article 用异步生产者发阅读事件，交给本地队列就返回，最终发给 broker 失败只记日志。之前的消费者遇到相同 `event_id` 不会重复计数，但消费端再幂等，也找不回一条从未抵达 Kafka 的事件。另一方面，开着 Kafka 配置而 broker 离线时，旧版创建生产者还会阻止 Article 启动。

**这一节只改生产端。** 仍使用原来的账号登录、阅读 Topic 和消费端事务，不新增命令行角色。读文章本身没有要提交的文章修改，所以这里不是把正文查询和写事件包进一个长事务，而是以一条 InnoDB 待发记录的提交为成功边界。

```text
用户已登录，GET /articles/pub/42 → 正文查询成功（Redis 命中或 MySQL 回源）
  ├─ 未配置 WEBOOK_KAFKA_BROKERS：沿用课程的关闭统计模式，不创建事件
  └─ 配置了 brokers：生成 event_id → 写 MySQL read_event_outbox
       ├─ 待发表写失败 → Article 返回 Unavailable，BFF 返回 503
       └─ 写成功 → 可以返回正文；不等 Kafka，也不等计数入库
                    ↓ 后台投递协程领取，提交短事务后再联络 Kafka
                    ├─ 未收到 ACK → 保留原 ID，延迟重试
                    └─ 收到 ACK → 删除本次领取的记录
                            ↓ 如果 ACK 后来不及删除，租约到期重投
                    原有 read-counter → 去重记录 + 阅读数更新在同一事务
```

#### 1. 配置和升级顺序

1. 已有第 21 节数据库：先运行 [022_read_event_outbox.sql](D:/Desktop/work/WeBook-rebuild-login/migrations/022_read_event_outbox.sql)。空库直接用新版 [schema.sql](D:/Desktop/work/WeBook-rebuild-login/schema.sql)。本节脚本只在临时库验收，不会自动迁移你的日常数据库。
2. 在 Article 和 read-counter 进程都配置 `WEBOOK_MYSQL_DSN` 与 `WEBOOK_KAFKA_BROKERS`（多个地址用逗号分隔）。保留源 Topic `webook.article.read` 和死信 Topic `webook.article.read.dlq`。启动方式仍是 `go run . article` 和 `go run . read-counter`。后台投递随 Article 一起运行；若所有 Article 实例都停机，待发记录会保留在 MySQL，直到配置了 brokers 的实例重新启动。
3. 线上若要撤回代码，先停止接收新读请求、等待发表清空，或保留一台新版 Article 继续投递。旧版并不认识这张表；回滚脚本只还原文件，不删除数据库事件。

#### 2. 先看请求线程：什么时候能返回正文？

`ArticleService` 只依赖“事件可以持久保存”的接口，Kafka 的网络延迟不在当前请求内。文章查询失败不会创建事件；两次独立阅读会生成两次 ID，而不是把相同用户和文章误当成同一次阅读。

```go
package main

import (
	"context"
	"errors"
	"fmt"
)

// Article 是业务层用的文章，不负责定义 JSON 格式。
type Article struct {
	ID      int64
	Title   string
	Content string
}

var ErrArticleNotFound = errors.New("article not found")

// ArticleRepository 是文章业务需要的存储能力。
type ArticleRepository interface {
	GetPubById(ctx context.Context, id int64) (Article, error)
}

var ErrReadNotStored = errors.New("read event not durably accepted")

type ArticleService struct {
	repo   ArticleRepository
	events ReadEventQueue
}

func NewArticleService(repo ArticleRepository, events ReadEventQueue) *ArticleService {
	return &ArticleService{repo: repo, events: events}
}

func (s *ArticleService) GetPubById(ctx context.Context, id, uid int64) (Article, error) {
	article, err := s.repo.GetPubById(ctx, id)
	if err != nil {
		return Article{}, err
	}
	if s.events != nil && uid > 0 {
		event, err := NewReadEvent(id, uid)
		if err != nil {
			return Article{}, fmt.Errorf("%w: create: %w", ErrReadNotStored, err)
		}
		if err := s.events.Enqueue(ctx, event); err != nil {
			return Article{}, fmt.Errorf("%w: enqueue: %w", ErrReadNotStored, err)
		}
	}
	return article, nil
}
```

#### 3. 再看 MySQL：一条记录是怎么从“待发”变成“可以删除”的？

下方的 `next_attempt_at` 有两个用途：失败后表示下次重试时间；领取后暂时推后 30 秒，表示本次投递的租约。领取的事务只负责挑行和更新，不含 Kafka 网络调用。`attempts` 既记录领取次数，又标识谁还有权清理这行：旧任务即使迟到，也不能删掉新任务已经接手的记录。

```sql
-- 对已存在的第 21 节库只需执行本文件。由 Article 写入，后台发送成功后删除。
CREATE TABLE IF NOT EXISTS read_event_outbox (
    event_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    article_id BIGINT NOT NULL,
    uid BIGINT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY idx_outbox_due (next_attempt_at, event_id)
) ENGINE=InnoDB;
```

```go
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Enqueue 成功表示 MySQL 已确认持久化，并不表示 Kafka 已经收到。
type ReadEventQueue interface {
	Enqueue(context.Context, ReadEvent) error
}

type readOutbox struct {
	db *sql.DB
}

func (q *readOutbox) Enqueue(ctx context.Context, event ReadEvent) error {
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	// 读正文没有额外业务写入。这里唯一的写操作用 InnoDB 的单语句事务。
	_, err := q.db.ExecContext(ctx,
		"INSERT INTO read_event_outbox (event_id, article_id, uid) VALUES (?, ?, ?)",
		event.EventID, event.ArticleID, event.UID)
	return err
}

type readDelivery struct {
	ReadEvent
	attempt int64
}

// claim 在短事务内领取一条。先提交再发 Kafka，网络等待期间不持有数据库锁。
// 如果领取后进程崩溃，租约超时即可重新领取，attempt 递增使旧任务失去修改权。
func (q *readOutbox) claim(ctx context.Context) (readDelivery, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return readDelivery{}, err
	}
	defer tx.Rollback()

	var d readDelivery
	err = tx.QueryRowContext(ctx, `SELECT event_id, article_id, uid, attempts
		FROM read_event_outbox WHERE next_attempt_at <= CURRENT_TIMESTAMP(6)
		ORDER BY next_attempt_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED`).
		Scan(&d.EventID, &d.ArticleID, &d.UID, &d.attempt)
	if err != nil {
		return readDelivery{}, err
	}
	d.attempt++
	_, err = tx.ExecContext(ctx, `UPDATE read_event_outbox
		SET attempts = ?, next_attempt_at = CURRENT_TIMESTAMP(6) + INTERVAL 30 SECOND
		WHERE event_id = ?`, d.attempt, d.EventID)
	if err != nil {
		return readDelivery{}, err
	}
	return d, tx.Commit()
}

func readRetryDelay(attempt int64) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	if attempt >= 6 {
		return 30 * time.Second
	}
	return time.Second << (attempt - 1)
}

// settle 只允许本次领取者操作。确认失败（包括 ACK 后断电）时，保留原 ID 等待重投。
func (q *readOutbox) settle(ctx context.Context, d readDelivery, acked bool) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result sql.Result
	var err error
	if acked {
		result, err = q.db.ExecContext(ctx,
			"DELETE FROM read_event_outbox WHERE event_id = ? AND attempts = ?", d.EventID, d.attempt)
	} else {
		seconds := int64(readRetryDelay(d.attempt) / time.Second)
		result, err = q.db.ExecContext(ctx, `UPDATE read_event_outbox
			SET next_attempt_at = CURRENT_TIMESTAMP(6) + INTERVAL ? SECOND
			WHERE event_id = ? AND attempts = ?`, seconds, d.EventID, d.attempt)
	}
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("delivery lease no longer owned")
	}
	return nil
}

func (q *readOutbox) relayOne(ctx context.Context, send func(ReadEvent) error) (bool, error) {
	d, err := q.claim(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return false, err // 不再发起新请求，租约到期后接手。
	}
	sendErr := send(d.ReadEvent)
	settleErr := q.settle(ctx, d, sendErr == nil)
	if sendErr != nil || settleErr != nil {
		return true, fmt.Errorf("event_id=%s attempt=%d acked=%t: %w",
			d.EventID, d.attempt, sendErr == nil, errors.Join(sendErr, settleErr))
	}
	return true, nil
}
```

**八股：为什么用 SKIP LOCKED？** 多个 Article 实例同时领取时，已被另一事务锁住的记录可以直接跳过。事务提交、锁释放后，靠时间租约防止立刻重复领取；租约到期使崩溃的任务可恢复。如果一次发送超过租约，仍可能重发，不能用租约替代消费端幂等。

#### 4. 谁负责重试？为什么换成同步生产者正文也不用等？

同步等待 ACK 的是后台投递协程，不是 HTTP 请求。连接在第一次有任务时才建立；失败后同一事件按 1、2、4、8、16、30 秒退避，之后最多每 30 秒安排一次重试，不因达到某个次数而删除。实际间隔还要加上网络等待和调度时间。`WaitForAll` 等待 Kafka 按当前 ISR 确认，不等于下游已经计数。单 broker 实验也没有验证多副本故障容忍。

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/IBM/sarama"
)

// 仅由 Article 的后台投递协程使用。没有待发事件时不建立 Kafka 连接。
type kafkaReadSender struct {
	brokers  []string
	producer sarama.SyncProducer
}

func (s *kafkaReadSender) close() {
	if s.producer != nil {
		if err := s.producer.Close(); err != nil {
			log.Printf("close read producer: %v", err)
		}
		s.producer = nil
	}
}

func (s *kafkaReadSender) send(event ReadEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if s.producer == nil {
		cfg := readKafkaConfig()
		cfg.Producer.Return.Successes = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Retry.Max = 2
		cfg.Producer.Timeout = 2 * time.Second
		cfg.Metadata.Retry.Max = 1
		cfg.Metadata.Timeout = 3 * time.Second
		cfg.Net.DialTimeout = 2 * time.Second
		cfg.Net.ReadTimeout = 3 * time.Second
		cfg.Net.WriteTimeout = 2 * time.Second
		p, err := sarama.NewSyncProducer(s.brokers, cfg)
		if err != nil {
			return err
		}
		s.producer = p
	}
	// 等到 broker 确认才允许删待发记录。超时结果不确定时也使用原 event_id 重投。
	_, _, err = s.producer.SendMessage(&sarama.ProducerMessage{
		Topic: readTopic,
		Key:   sarama.StringEncoder(strconv.FormatInt(event.ArticleID, 10)),
		Value: sarama.ByteEncoder(body),
	})
	if err != nil {
		s.close()
	}
	return err
}

func (q *readOutbox) run(ctx context.Context, brokers []string) {
	sender := kafkaReadSender{brokers: brokers}
	defer sender.close()
	var failures int64
	for ctx.Err() == nil {
		found, err := q.relayOne(ctx, sender.send)
		if ctx.Err() != nil {
			return
		}
		delay := 250 * time.Millisecond
		if err != nil {
			// 除单条事件的持久化重试时间外，连续故障也要让整个 worker 放慢。
			failures++
			delay = readRetryDelay(failures)
			log.Printf("read outbox: %v; worker retry in %v", err, delay)
		} else {
			failures = 0
			if found {
				continue // 有积压时连续发送，不为每条事件额外等待轮询间隔。
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// 停机时最多等一个排空预算；未确认的记录仍在 MySQL，重启后可恢复。
func (q *readOutbox) start(ctx context.Context, brokers []string) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.run(ctx, brokers)
	}()
	return func() {
		cancel()
		timer := time.NewTimer(shutdownGrace)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			log.Print("stopping read outbox: in-flight record will be retried after its lease expires")
		}
	}
}
```

装配点为 Article 的启动函数，新增的协程在服务停机时也会收到取消通知。

```go
func runArticleServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return fmt.Errorf("set WEBOOK_MYSQL_DSN before starting the article server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	var repo ArticleRepository = NewMySQLArticleRepository(db)
	if addr := os.Getenv("WEBOOK_REDIS_ADDR"); addr != "" {
		cache := redis.NewClient(&redis.Options{
			Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1,
		})
		defer cache.Close()
		repo = NewCachedArticleRepository(repo, cache)
	}
	ctx, stop := shutdownSignal()
	defer stop()
	var events ReadEventQueue
	if addrs := os.Getenv("WEBOOK_KAFKA_BROKERS"); addrs != "" {
		outbox := &readOutbox{db: db}
		stopRelay := outbox.start(ctx, strings.Split(addrs, ","))
		defer stopRelay()
		events = outbox
	} else {
		log.Print("WEBOOK_KAFKA_BROKERS unset: read events disabled")
	}
	svc := NewArticleService(repo, events)
	handler := &ArticleRPCServer{svc: svc}
	server := grpc.NewServer()
	articlev1.RegisterArticleServiceServer(server, handler)

	listener, err := net.Listen("tcp", envAddress("WEBOOK_ARTICLE_LISTEN_ADDR", articleRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
```

#### 5. 故障验证：三次阅读为什么允许出现四条 Kafka 记录？

| 实际操作 | 验收结果 |
|---|---|
| 不启动 Kafka，先启动 Article，带登录身份读两次 42 | 两次 200；实际发送失败，待发 2、已计数 0 |
| 强停并重启 Article，然后启动 Kafka 和消费者 | 原两条 ID 都有消费收据，待发 0，已计数 2 |
| 第三次阅读时用临时触发器阻止 ACK 后的 DELETE，再强停 Article | 同一 ID 既有消费收据，又仍在待发表中 |
| 移除触发器、重启 Article，等租约到期 | 源 Topic 有 4 条记录，消费组提交位置 4，待发 0，唯一收据和阅读数均为 3 |
| 临时阻止待发表 INSERT | 返回 503，没有新增 Kafka 记录，阅读数仍为 3 |

**这里的保证是“已持久化事件至少投递一次 + 按 event_id 幂等计数”。** Kafka 和 MySQL 不在一个原子事务里，ACK 后进程退出仍会导致重复。若 MySQL 提交后响应恰好丢失、用户重新发起 HTTP 请求，两次请求会有不同 ID。本节不承诺按“用户实际看到页面的次数”精确计数。MySQL 可用是新成功条件：即便 Redis 命中正文，开启统计后每次登录阅读仍增加一次 MySQL 写；Kafka 长期故障要关注积压与磁盘余量。

无需修改业务代码即可查待发量、最老一条的年龄和最大尝试次数：

```sql
SELECT COUNT(*) AS pending,
       COALESCE(TIMESTAMPDIFF(SECOND, MIN(created_at), CURRENT_TIMESTAMP), 0) AS oldest_seconds,
       COALESCE(MAX(attempts), 0) AS max_attempts
FROM read_event_outbox;
```

在本目录用 PowerShell 7 复现，运行时路径可按机器调整：

```powershell
pwsh -NoProfile -File lesson22-evidence/Verify-Outbox.ps1 -ProjectRoot . -RedisBin '../.webook-login-tools/redis/Redis-8.4.7-Windows-x64-msys2' -JavaExe '../.webook-kafka-tools/jdk-17.0.16+8-jre/bin/java.exe' -KafkaRoot '../.webook-kafka-tools/kafka_2.13-3.9.1'
```

[真实故障日志](D:/Desktop/work/WeBook-rebuild-login/lesson22-evidence/integration.log) · [验证脚本](D:/Desktop/work/WeBook-rebuild-login/lesson22-evidence/Verify-Outbox.ps1) · [测试和回滚记录](D:/Desktop/work/WeBook-rebuild-login/lesson22-evidence/VERIFICATION.txt)


## 三、附录 A：每一节手撕时可能踩的坑

下面区分「本课程实测过的现象」和「手写时可能发生的错误」。后者是自查清单，不代表它一定在这份工程里出现过。

### 踩坑 01 · 路由能匹配，不代表参数合法

`:id` 会匹配 `abc`；`ctx.Param` 也不读取 `?id=44`。优先分别测 `42`、`abc` 和一个不匹配的路径，区分是不是走到了 handler。只看 HTTP 200 还可能误判早期的业务错误响应。

### 踩坑 02 · 自己会写方法，却漏了把对象交给它

容易把 `pub.GET(..., h.PubDetail)` 写成立即调用，或者把每次请求的 UID 存到共享 `h`。从 `NewArticleHandler` 的调用点一直看到路由注册；依赖在启动时装配，ID 和 UID 从当前请求取。

### 踩坑 03 · 把数据库故障当成文章不存在

不能用一个 `err != nil` 就返回 404。分别测「查询成功但没有行」和「数据库停了」；前者才能对应 `sql.ErrNoRows`。`sql.Open` 得到的是连接池句柄，启动连通性要看 `PingContext`，不能把能创建句柄当成能执行查询。

### 踩坑 04 · 混淆生成客户端、本地业务对象和字段编号

`h.svc` 与 `a.svc` 同名但类型不同；`aid = 1` 里的 `1` 是 Protobuf 字段编号，实际值可以是 `42`。拿一个请求分别在客户端构造 `Aid`、服务端 `GetAid` 和 BFF 状态映射三处追踪，不靠方法名猜是否跨网络。

### 踩坑 05 · 中间件没过，或者取出来的值类型不对

`ctx.Set("user", *claims)` 存的是值，后面必须断言成同一种类型。缺键和断言失败都会 panic；检查路由是否先挂了认证中间件，而不是在 handler 里临时相信 URL 的 UID。练习签发命令不是注册登录接口，不要拿它充当身份校验。

### 踩坑 06 · 把 Redis 报错当成「未撤销」，或注销错了粒度

`EXISTS=0` 和 `EXISTS` 返回错误不是一回事；先判错误，否则已退出的令牌在故障时可能被放行。键应按会话 `ssid` 而非用户 `uid`，TTL 对应令牌剩余有效期。要保持撤销语义，部署时还要考虑撤销记录丢失的问题。

### 踩坑 07 · SQL 的占位符顺序和调用参数顺序不一致

早期互动 SQL 先匹配 `user_id` 再按 `article_id` 过滤，Go 调用却容易按方法参数顺序传。用同一篇文章的两个用户对照 `liked`，再用真正零赞文章验证 `0/false`；只测一个用户时，错值可能刚好看不出来。

### 踩坑 08 · 用零值掩盖「没有数据」

正文先装好也不会自动发出，互动失败分支里一旦还有 `return`，依旧到不了最终 `ctx.JSON`。对照两条原始 JSON：真正零赞必须有互动对象，查失败必须是 `interaction:null`，不要只看状态码。

### 踩坑 09 · 新建子超时却切断了父级取消

用 `context.Background()` 新建互动超时会丢掉上游取消；把互动超时直接当成整次请求耗时也会误判。顺着请求 Context、两路共享预算和互动子预算画时间线，分别测服务停机和服务还活着但查得慢。

### 踩坑 10 · 用一个共享 `err` 或让互动错误取消正文

两个 goroutine 同时写外层同一个错误变量会产生数据竞争；即使不抢变量，直接 `return intrErr` 给 `errgroup` 也会破坏可选语义。每个结果一个写者，`Wait` 后再读；用双表锁验证互动先失败时正文仍能继续。

### 踩坑 11 · 每个请求重建熔断器，或者半开时放行所有请求

每次创建会把失败次数归零；共享状态又必须避免并发抢探针、旧轮次回包污染新状态。锁只持有到状态更新完成，不跨 RPC；测试断言同一时刻只允许一个探针，并用服务端日志区分「调用失败」和「根本没发」。

### 踩坑 12 · 用翻转代替设置，或把漏传当取消

`toggle` 在一次超时重试后可能把刚点过的赞取消；`bool` 零值也不能区分漏传和显式 `false`。接收端用 `*bool` 验证，持久层靠复合主键兜并发。不要用「先查询没点，再无约束插入」来代替唯一键。

### 踩坑 13 · 事务写了两表，但计数依旧错

无条件 `+1/-1` 即使在事务内也不幂等；一处用 `tx`、另一处误用 `db` 则不在同一事务。回填时还要防 `LEFT JOIN + COUNT(*)` 把零赞算成 1。先对照 `delta` 的四种状态，再制造计数写失败查两张表，不只看 HTTP 结果。

### 踩坑 14 · 把异步生产者接手当成消息已到 Kafka

`Input() <- msg` 只表示本地 Producer 接手，HTTP 成功也不代表阅读事件已落盘。用三处证据定位：文章 RPC 确实查到了内容、broker offset 真的推进、MySQL 计数何时改变。读生产者错误通道，别只等消费者日志。

### 踩坑 15 · 去重键选错，或者顺序对了却不是一个事务

`(article_id, uid)` 会吞掉正常重复阅读；消费时重新生成 ID 则会放过消息重放。`MarkMessage` 只是本地标记，不等于已提交。如果在旧 Topic 中有不带 ID 的积压，新消费者不会正常处理它们，需要另做兼容或迁移，不能当成无影响切换。

### 踩坑 16 · 把刷新工作塞回查询，或把缓存空缺当成空榜

MySQL 新数据不等于 Redis 快照已更新；先比 `generated_at` 再看排序。分清 `redis.Nil`（无快照）与合法 `items:[]`（生成过，只是没有榜项）。同分排序没有次键还可能让榜单看起来无缘无故变化。

### 踩坑 17 · 从停机或最后访问时刻开始给旧快照续命

用访问时间算年龄，读一次就可能让旧榜一直活着。只用原 `generated_at`；无快照、快照年纪太大、以及有一份合法空快照是三种情况。冷进程没有另一个进程的内存，不能用暖实例的 200 推断重启后也有结果。

### 踩坑 18 · 只比 P95，或把 BFF 入站数当成实际 RPC 数

A 所有响应都失败，也能算出 P95；只有正文正确的请求才能计成功正文耗时。发包要按计划而非等上一条返回；合并原始样本后重算 P95，不平均每轮 P95。用互动服务端入口计数，健康检查、故障样本和恢复检查要分开。

### 踩坑 19 · 遇到的问题：半开 RPC 发生 panic 后，探测名额没有释放

**现象（回归测试复现）：**旧版的 `finish` 写在 `queryInteraction` 末尾。`allow` 已把 `probing` 设为 `true`，随后互动 RPC 发生 panic，函数跳过普通末尾。测试在同一个 goroutine 的调用方恢复了 panic，进程仍在，但下一次尝试仍收到 `interaction query circuit open`。

**根因：**拿到半开探测名额后，只在正常返回路径归还；只要 `probing` 还是 `true`，即使冷却时间早已过，`allow` 也不放行下一个探测。

**修复和验证：**在 `allow` 放行后、调用 RPC 前登记 `defer`，让 `finish` 在退场时归还名额，panic 照常传播。同一用例旧版失败、新版通过；这个改动不是用 Gin Recovery 捕获子 goroutine 的 panic。

### 踩坑 20 · 把第一个请求的取消传给所有等待者，或在 DLQ 确认前就 Mark

**正文这边：**误把发起共享加载的请求 Context 直接交给数据库。第一个请求断开后，后面的请求会一起收到取消错误。把“每个请求是否继续等待”与“共享加载什么时候超时”拆开。

**消息这边：**先 `MarkMessage` 再发 DLQ 会留下交接失败却可能已越过源消息的窗口。先等 DLQ broker ACK；而 MySQL 失败不是毒丸，不能用 DLQ 把未成功计数的正常事件静默跳过。

### 踩坑 21 · 旧版没有 users 表，为什么新用户会“继承”点赞？

旧版用本机测试令牌模拟 UID，文章 42 已有用户 7、9 的赞。若新账号从 1 自增，第 7 个注册者就可能看到不属于自己的旧关系。新库从 1000000 起步，旧库迁移还要避开已有点赞中的最大 UID。迁移前停旧写入；从测试版切换时应替换测试签名密钥，避免旧练习令牌混入新环境。实测在隔离库插入 UID 1500000 的历史关系，升级 SQL 连跑两次，新插入用户的 ID 是 1500001。

### 踩坑 22 · 等到 Kafka ACK，不等于待发表记录已经清掉

故障注入时，Kafka 已经接收第三条阅读事件，MySQL 却无法删除待发记录。重启后 Kafka 确实收到了第 4 条消息。解决办法不是重试时生成新 ID，而是重发原 ID，用原有消费者的去重事务保证只记 3 次。若反过来先删记录再发送，一旦进程崩溃就连重试依据都没有了。

## 四、附录 B：真要从零手撕，最难的三个挫折

### 难点 1 · 多进程装配看起来都正常，但请求就是没走对

**会卡在哪里：**HTTP 能连，Redis 也启动了，但 GET 仍 401/503，或者文章服务日志从来没出现 `aid=42 uid=7`。也可能是有人给了正确的接口定义，却没把正确实例注入 `h.svc`；代码里到处是 `GetPubById`，读了半天仍不知道是在调用本地函数还是在发网络请求。

**为什么难：**启动时构造对象和请求到来时执行 handler 是两条时间线；HTTP、gRPC、SQL 有各自的错误，不会自动告诉你是哪一层出错。

**我的做法：**先把最小的 42 在单进程走通，再依次打开 MySQL、文章 gRPC、认证和互动。每接一层，写下「谁创建对象 → 谁传给谁 → 请求时由谁使用」；同时保留一个失败探针。排查从 HTTP 状态/业务码开始，再看服务端是否真的收到 `aid/uid`，最后查 SQL；不要同时改路由、JWT 和 gRPC 连接。

**做到什么算过关：**不用猜，能解释 400、401、404、500、503 分别在哪一层产生，并能用一条请求和对应日志证明。

### 难点 2 · 幂等和事务写得像是对的，却没在故障的那一瞬间验证

**会卡在哪里：**普通点赞和正常消费都成功，于是以为一致性没问题。压力一上来，重复点赞多加了计数；或者消费者重启后，两条阅读变成三条。只听说「用了事务」「用了 Kafka」，看不到哪里会漏记、哪里会重计。

**为什么难：**点赞的难点是**到底改没改状态**，不是每次事务里都做加减；阅读的难点是**MySQL 和 Kafka 各有自己的提交点**，一个数据库事务不能替 Kafka 一起提交。

**我的做法：**先写预期状态表。点赞的 `true/true/false/false/true` 应让关系行和计数同走 `1/1/0/0/1`；阅读的「事件 A 失败 → 重试成功 → 提交后强杀 → 重放 A → 处理 B」应最终只记 2 次。用真实 MySQL 触发器制造第二次 SQL 写入失败，并用独立测试进程卡在 SQL 成功与 Kafka 标记之间再强杀。每一步都查**关系行、计数、去重记录和 broker 中的已提交 offset**，不相信只有成功日志的测试。

**做到什么算过关：**能让旧版在同一个实验里稳定暴露问题，也能让新版在一样的失败点给出正确结果；知道这仍没有解决生产者端所有丢失窗口。

### 难点 3 · 既要降级正确，又要拿出可辩护的压测数据

**会卡在哪里：**加了并发后互动失败取消了正文；给互动加短超时却发现每条请求仍会打进故障服务；给热榜加内存缓存又总是回旧榜。最后压测表上 P95 不错，但统计里根本没检查正文，也分不清 RPC 是发起了还是实际到达了。

**为什么难：**「是否允许失败」「等多久」「后续发不发」「失败时回什么」是四种决策。实验如果同时动负载、环境和故障条件，就无法把指标变化对回这些决策。

**我的做法：**严格按第 08–11 节逐个引入：先让正文能降级返回，再缩短单次等待，再并发，最后减少故障调用。每步都留正常、变慢、只停互动的反例；Redis 旧榜另测暖、冷、过龄和恢复。最后同下游、同故障、同到达率做 A/B/B/A；正文要查实际内容，RPC 去服务端计数，P95 与 P99 一起读。

**做到什么算过关：**能用真实样本说明「为什么 P95 很快但 P99 还有约 100 ms」，也能说明故障期保住的是正文而不是互动，更不会把 25 请求/秒实验写成系统容量上限。

---

**手撕时最实用的顺序：**每次只新增一条可验证的能力。先记下失败会是什么样，再写最少的代码让成功和失败都能区分。回头复盘，最能说明能力的不是目录里有多少个组件，而是你能从一个真实请求讲到数据落库、故障边界和验证证据。

## 五、项目检阅 · 第 21 节后的取舍与优先级

> 第 22 节更新：下表第 1 项的持久化、失败重试、离线启动和 ACK 后重投已实现并实测。以下原文保留当时的评审背景，其余改进保持原状。

**定位：**这是一个可以从注册、登录一路演示到读文章、点赞、消费阅读事件和看热榜的 Go 后端项目；它更适合展示「故障发生后，哪些数据必须正确，哪些能力允许暂时缺失」，而不是宣称做完了完整内容平台。没有文章创作/发布、邮箱所有权验证、找回密码或生产部署流程。

**保留的设计。** BFF 负责聚合，不直接持有业务库；互动不可用时显式表示缺失，而非伪造零赞。点赞把关系和增量放在一个事务内；阅读消费者把去重收据和计数放在一个事务内。Redis 的三个角色也要区分：正文缓存可回源，热榜可返回有年龄上限的旧快照，会话撤销查询失败则拒绝受保护请求。它们的故障策略不该统一。

| 优先级 | 代码与观察 | 建议及验收方式 |
|---|---|---|
| 1 | [文章服务](D:/Desktop/work/WeBook-rebuild-login/article_service.go) 和 [Kafka 生产端](D:/Desktop/work/WeBook-rebuild-login/read_events.go)：运行时只等本地入队，最终发送失败只记日志；[启动入口](D:/Desktop/work/WeBook-rebuild-login/article_rpc.go) 配置了 Kafka 时，生产者初始化失败却会中止文章进程。 | **先明确阅读统计允许丢多少。** 分别测试“启动时 Kafka 挂了”和“运行中挂了”，记录正文成功数、入队失败、投递失败、消费积压。若要求不漏，才引入持久事件记录和重试，并重新评估正文延迟。消费幂等不等于端到端不丢。 |
| 2 | [消费者](D:/Desktop/work/WeBook-rebuild-login/read_events.go)：坏 JSON 能送 DLQ，但有效事件缺计数行会持续失败；目前只有错误日志与不标记进度。 | 按分区监控 lag、同一 offset 的连续失败次数；加有界退避、告警和补行后重放的流程。验证修复后后续消息能继续，计数只增加一次。去重收据清理应覆盖允许重放的时间窗口。 |
| 3 | [热榜刷新](D:/Desktop/work/WeBook-rebuild-login/ranking.go) 只跑一轮。Redis TTL 5 分钟；[本地快照](D:/Desktop/work/WeBook-rebuild-login/ranking_local.go) 从生成时起最多用 10 分钟。 | 先让外部调度每 1–2 分钟触发一次并防重叠，监控最近成功时间。漏跑时验证暖实例能兜底、冷实例明确返回 503；再根据数据量评估全表排序。 |
| 4 | [点赞仓库](D:/Desktop/work/WeBook-rebuild-login/interaction_repository.go) 对同一篇文章的计数行串行加锁，重复点赞也先等这把锁。 | 这是单文章热点风险，不是锁住整库。先对比相同总请求量下单文章与多文章的锁等待、P95、吞吐及最终计数，再决定是否值得用异步聚合换取最终一致性。 |
| 5 | [正文缓存](D:/Desktop/work/WeBook-rebuild-login/article_cache.go) 的请求合并是进程内的，正文尚无更新入口。 | 将来新增更新接口时，把“并发旧查询在删缓存后回填旧值”做成测试，按可接受的陈旧时间选短 TTL 或版本校验。 |
| 6 | 部分历史实验脚本默认依赖已移动的原版工程工具目录，现有课件快照和当前源码不完全相同。 | 按实验固定源码版本，工具路径走参数，分开跑常规测试、真实外部依赖实验、故障压测。第 18 节的数字仅属于那次故障对照，不代表第 21 节登录性能。 |

以上是对当前源码和历次实验的评审。第 21 节重新跑的是登录相关链路、常规测试与竞态检查，不把历史 Kafka 故障实验或旧压测当作本次重新测得的数据。
