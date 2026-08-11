# 本地或内网部署 Langfuse

本目录不复制 Langfuse 的大型基础设施配置，以免长期维护一份过期 fork。部署时使用
Langfuse 官方仓库和官方 Compose；STA 项目只负责通过 SDK 发送经过脱敏的 trace。

官方来源：

- 自托管说明：https://langfuse.com/self-hosting
- GitHub 与 Docker Compose：https://github.com/langfuse/langfuse
- LangGraph integration：https://langfuse.com/integrations/frameworks/langgraph

## 本机验收

在独立目录执行官方流程：

```bash
git clone --depth=1 https://github.com/langfuse/langfuse.git
cd langfuse
docker compose up -d
```

1. 浏览器打开 `http://127.0.0.1:3000`。
2. 创建本地账号和 `sta-recovery` project。
3. 在 project settings 创建 public/secret key。
4. 把 key 写入 STA 项目未跟踪的 `.env`，不要写入本目录或提交 Git。
5. 保持 `OBSERVABILITY_INCLUDE_PAYLOADS=false`，启动 `uv run sta-recovery serve`。
6. 请求 `GET http://127.0.0.1:8091/api/v1/observability`，确认 provider 为 `langfuse`、
   enabled 为 `true`、payload_capture 为 `hidden`。
7. 从飞书创建案件并至少完成一次 resume，在 Langfuse 中按 `thread_id` 查 Session。

## 网络关系

- STA 服务运行在宿主机：`LANGFUSE_BASE_URL=http://127.0.0.1:3000`。
- STA 服务也运行在 Compose：使用 Langfuse Web 服务在容器网络内的服务名，不要使用
  容器自身的 `127.0.0.1`。
- 正式内网部署：在反向代理启用 TLS、认证和访问控制，只允许 STA 服务访问 ingestion，
  只允许授权人员访问 UI。

## 数据安全

应用默认在 OpenTelemetry export stage 替换可能含业务数据的属性。平台仍会收到：

- Node / span 名称、父子关系和时间；
- operation（start/resume）、service 和 framework；
- 用于归组的生成案件 `thread_id` / Session；
- 异常类型，但不含默认被隐藏的异常正文。

不要在未经业务与安全负责人评审时设置 `OBSERVABILITY_INCLUDE_PAYLOADS=true`。即使平台
部署在内网，完整 State 也可能包含 STA、SKU、SQL preview、审批评论和下游返回数据。

## 停止本地平台

在官方 Langfuse 仓库目录运行：

```bash
docker compose down
```

不要使用 `down -v`，除非明确要删除本地观测数据卷。
