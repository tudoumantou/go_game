# deploy/k8s —— 生产 K8s 编排（设计文档 19.6）

**落地顺序**（19.6 节末）：P7 先把网关/登录服迁上 K8s（无状态、收益快）；游戏服/中心服
等优雅关闭（第 18 章）验收通过后再迁——有状态服务上 K8s 的前提是关闭编排可靠。

## 结构

```
base/         公共清单（namespace + configmaps + secrets）
workloads/    六类服务工作负载（gateway/login = Deployment+HPA；game/center/nats = StatefulSet；cross = Deployment）
overlays/     dev / prod kustomize overlay（副本数、镜像 tag）
middlewares/  中间件 Operator CR 说明（不手写 Deployment）
```

## NATS 集群（跨服玩法 + 跨节点 relay 的唯一数据面）

三节点 StatefulSet（`workloads/nats/`）+ headless Service，静态 routes 指向
`nats-0/1/2.nats-headless:6222`。game/center 的 `NATS_URL` 列全部三个节点，
任一节点宕机由 nats.go 自动换节点重连。**没有降级路径**：NATS 全挂 = 跨服玩法
与跨节点投递同时不可用。

TLS 证书私钥严禁入库。`nats-tls` Secret 必须手工创建（或用 cert-manager 签发）：

```bash
# 本地自签（仅开发；生产用公司 CA / cert-manager 签同名文件）
./scripts/gen-nats-certs.sh
kubectl -n game-study create secret generic nats-tls \
  --from-file=ca.pem=deploy/nats/certs/ca.pem \
  --from-file=server.pem=deploy/nats/certs/server.pem \
  --from-file=server-key.pem=deploy/nats/certs/server-key.pem
```

账号在 `base/secrets/nats.yaml` 的 `auth.conf`（dev 占位）：一个节点一个账号，
publish 权限精确到 `*.from.{自己}`——这是「from_node 不可伪造」的服务端一层。
**prod overlay 必须同时替换 server.env、nats-auth Secret 与 NATS_URL 里的前缀**，
否则权限规则（如 `dev.relay.*`）与实际流量（`prod.relay.*`）对不上，表现为
所有跨服消息被静默拒收（异步错误从 `Config.ErrorHandler` 打 warn 日志）。


## 使用

```bash
# 本地渲染校验（不 apply）
kustomize build overlays/prod

# 部署（P7 阶段，且优雅关闭验收后）
kustomize build overlays/prod | kubectl apply -f -
```

## 探针说明（19.6 表）

P0 占位用 TCP 探针保证可运行；P1/P2 按探针表替换：

| 服务 | startupProbe | readinessProbe | livenessProbe |
| --- | --- | --- | --- |
| 网关/登录 | HTTP `/healthz`（metrics 端口） | HTTP `/readyz`（校验 Redis/MySQL） | HTTP `/healthz` |
| 游戏 | HTTP `/healthz`（metrics 端口） | HTTP `/readyz`（校验 Redis/MySQL） | HTTP `/healthz` |
| 中心/跨服 | HTTP `/healthz` | HTTP `/readyz` | HTTP `/healthz` |

**探针语义（P7 已全部落地）**：

- `/healthz` —— 只回答「进程活着吗」，**不查任何依赖**。中间件短时抖动不应让全部 Pod 一起重启。
- `/readyz` —— 回答「能接业务流量吗」，Redis/MySQL 探活失败返回 503，K8s 从 Endpoints 摘除该实例。
- `/metrics` —— Prometheus 抓取（见下方监控一节）。

> P0 阶段的 TCP 探针已全部替换为 HTTP 探针（TCP 探针在「进程活着但 DB 断了」时仍报就绪，会让流量打到不可用实例）。

## 监控（P7）

| 文件 | 用途 |
| --- | --- |
| `deploy/k8s/monitoring/servicemonitor.yaml` | ServiceMonitor + PrometheusRule（Prometheus Operator 场景） |
| `deploy/monitoring/prometheus.yml` | 抓取配置（docker compose 场景） |
| `deploy/monitoring/rules/gs-alerts.yml` | 告警规则（9 条） |
| `deploy/monitoring/grafana/` | 看板 `gs-overview`（5 分区 15 面板）+ 数据源自动注册 |

前提：集群装了 kube-prometheus-stack。各 workload 的 Service 已打 `metrics: enabled` 标签，ServiceMonitor 据此动态发现，扩容后自动纳入。

```bash
kubectl apply -f deploy/k8s/monitoring/
```

指标清单与告警阈值见设计文档 20.3.1。
