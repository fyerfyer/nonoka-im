# Nonoka IM Web App

官方 Web 客户端，基于 Next.js 16 App Router + TypeScript + Tailwind CSS + shadcn/ui 构建。

## 技术栈

| 维度     | 选择                                        |
| -------- | ------------------------------------------- |
| 框架     | Next.js 16 (App Router)                     |
| 语言     | TypeScript                                  |
| 样式     | Tailwind CSS 4                              |
| 组件库   | shadcn/ui + @base-ui/react                  |
| 状态管理 | Zustand                                     |
| 实时通信 | 原生 WebSocket + protobufjs                 |
| 字体     | Inter (next/font/google) + 中文系统字体回退 |

## 目录结构

```text
web/app/
├── app/                        # Next.js App Router
│   ├── (auth)/login/           # 登录页（注册在同一认证流程内）
│   ├── (workspace)/chat/       # 聊天主页与会话详情
│   ├── (workspace)/agents/     # Agent 目录、创建向导、详情（overview/build/runs）
│   ├── (workspace)/approvals/  # 待审批列表
│   ├── (workspace)/developer/  # External Bot Developer Console
│   ├── (workspace)/admin/      # 平台管理、配额、审计、DLQ
│   ├── layout.tsx              # 根布局（字体、AuthInitializer）
│   └── globals.css             # 全局样式与主题变量
├── components/
│   ├── auth/                   # 登录/注册表单
│   ├── chat/                   # 会话、消息、附件 tray、审批卡片、source chips
│   ├── agents/                 # Agent 目录/向导/详情/版本与 access 面板
│   ├── approvals/              # 待审批视图
│   ├── developer/              # Bot、token、Webhook 与投递日志
│   ├── admin/                  # 模型、配额、审计、DLQ 管理
│   ├── workspace/              # 工作区导航与布局
│   └── ui/                     # shadcn/ui 组件
├── hooks/                      # 认证、实时连接、会话、审批、媒体与 presence
├── lib/
│   ├── api/                    # agents / bots / system API 封装
│   ├── api.ts                  # HTTP API 与错误处理
│   ├── realtime.ts             # RealtimeClient（WS + Protobuf）
│   ├── media.ts                # 签名媒体 URL 与上传
│   ├── topic.ts                # P2P / Group Topic 生成与解析
│   ├── uuid.ts                 # client_msg_id 生成
│   └── proto/                  # protobufjs 生成的代码
├── stores/                     # auth / chat / run stream 状态
└── types/                      # TypeScript 类型
```

## 开发

### 安装依赖

```bash
cd web/app
pnpm install
```

### 启动开发服务器

```bash
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 pnpm dev
```

默认监听 [http://localhost:3000](http://localhost:3000)（Next.js `next dev` 默认端口）。`make demo` 的 Web 容器监听容器内 3000，并映射到宿主机 [http://localhost:3001](http://localhost:3001)。本地若想固定 3001，使用 `pnpm dev -- -p 3001`。

### 后端地址与多网关

前端默认连接本机后端：

- HTTP API: `http://127.0.0.1:8000/v1`
- WebSocket: `ws://127.0.0.1:8000/ws`

可通过 `NEXT_PUBLIC_API_BASE_URL` 覆盖；该变量会在 Next.js 构建/启动时注入浏览器端代码。

实时连接默认调用 `GET /v1/dispatch/gateway` 自动发现 Gateway：`gatewayUrl` 作为首选地址，`gatewayUrls` 作为候选列表。连接失败会依次尝试剩余地址，断线重连会从下一个地址开始轮转；无需在前端硬编码静态 gateway 列表。

如果 Gateway 与 API 不同源，构建/启动时必须把它们的 HTTP/WS origin 加入 CSP：

```bash
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 \
NEXT_PUBLIC_GATEWAY_ORIGINS=http://127.0.0.1:8001,ws://127.0.0.1:8001 \
pnpm dev
```

`NEXT_PUBLIC_GATEWAY_ORIGINS` 是逗号分隔的 origin；`next.config.ts` 会校验协议、去掉路径并分别加入 `connect-src`，Dockerfile 也以同名 build arg 接收。

### 生成 Protobuf 代码

当后端 `api/im/v1/*.proto` 发生变更时：

```bash
pnpm proto:gen
git diff -- lib/proto/im.js lib/proto/im.d.ts
```

CI 目前不自动检查 `lib/proto/` 的漂移（`pbjs` 输出受 pnpm lockfile 和生成器版本影响）；提交前请运行上面的命令并确认 diff 只包含预期的 proto 变更。

### 代码格式化

```bash
pnpm format
```

## 已完成功能

- [x] 用户注册 / 登录 / Token 持久化与刷新
- [x] WebSocket 认证、心跳、断线重连
- [x] 单聊（P2P）实时消息收发与历史消息拉取
- [x] 群聊创建、用户搜索、群消息广播
- [x] 会话列表（最近消息预览、未读数、群名称）
- [x] 消息状态：sending / sent / delivered / read
- [x] 消息搜索、撤回、附件上传/签名媒体 URL、source chips
- [x] Agent 目录/创建/版本/运行详情、审批卡片与流式回复
- [x] External Bot Developer Console（`/developer`）
- [x] 平台管理、配额、审计、DLQ（`/admin`）
- [x] 响应式布局（桌面双栏 / 移动端单栏）

## 已知限制

- 文本、图片与文件附件已支持；语音消息和通话尚未实现
- 暗黑模式已预留 CSS 变量，部分管理页面适配不完整
- 浏览器端需要能访问 `NEXT_PUBLIC_API_BASE_URL` 指向的 HTTP 与 WebSocket 后端
