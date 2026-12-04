# svcforge-gateway 独立 Compose Demo

Docker 直接用当前仓库的代码构建网关，不需要本机安装 Go、protoc，也不需要登录 GitHub 或连接真实业务服务。首次构建需要联网拉取公共 Docker 镜像和 Go 模块；目录内已包含生成好的 protobuf Go 代码。

## 启动并验证

从仓库根目录运行（需要 Docker Compose v2 或更新版本）：

```bash
cd examples/docker-compose
docker compose up -d --build
bash smoke.sh
docker compose down
```

宿主机只监听 `127.0.0.1:18080`。如端口被占用，在同一终端先执行 `export GATEWAY_PORT=18081`。Consul、模拟 gRPC 服务和模拟 HTTP 服务均不暴露宿主机端口。Consul 为开发模式，仅供本地测试。

## 场景一：不重启网关，服务上线后出现动态路由

先运行 `docker compose down`，再执行：

```bash
docker compose up -d --build gateway
BASE="http://127.0.0.1:${GATEWAY_PORT:-18080}"
curl -i "$BASE/api/v1/catalog/items/42"           # 404：服务还未发布路由

docker compose up -d catalog
bash smoke.sh                                    # 自动等 Consul 健康检查和网关拉取
curl -fsS "$BASE/api/v1/catalog/items/42"         # 返回 demo-42
docker compose exec -T consul consul kv get -keys svcforge/routes/v1/  # 列出发布的路由清单
```

`catalogpb/catalog.proto` 用 `google.api.http` 定义 HTTP 路由。catalog 启动时注册实例并发布 manifest；网关只配置了服务名和允许的路径前缀，没有写死该 HTTP 路由或 gRPC 地址。Consul gRPC 健康检查每 10 秒执行，网关每 1 秒拉取。

## 场景二：同一路由按上游响应头自动识别 JSON 或 SSE

```bash
BASE="http://127.0.0.1:${GATEWAY_PORT:-18080}"
curl -i "$BASE/v1/chat/completions" \
  -H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
  -d '{"stream":false}'
curl -iN "$BASE/v1/chat/completions" \
  -H 'Content-Type: application/json' -H 'Accept: application/json' \
  -d '{"stream":true}'
```

请求体的 `stream` 只决定 **mock 上游** 返回哪种响应。网关根据上游 `Content-Type` 转发，既不相信客户端的 `Accept`，也不需要路由配置 `stream`。SSE 第一帧应立即可见，约 3 秒后收到 `[DONE]`。

## 文件

- `compose.yaml`：Consul、网关、模拟 gRPC 和模拟 HTTP。
- `config/gateway/base.yaml`：前缀白名单及静态 HTTP 代理。
- `config/catalog/base.yaml`：注册中心地址与路由发布开关。
- `smoke.sh`：动态发现、JSON、SSE 首帧以及完整输出。
