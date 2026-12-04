# 参考

这里是可以查表的接口和配置事实。协议/配置的最终事实来源是 proto、`configs/*.yaml` 和代码；文档负责解释和索引。

| 文档                                 | 内容                                                       |
| ------------------------------------ | ---------------------------------------------------------- |
| [configuration.md](configuration.md) | 配置优先级、`configs/` 文件矩阵、关键字段和环境变量        |
| [http-api.md](http-api.md)           | HTTP 错误信封、分页、幂等、Agent DTO、路由清单、手写路由   |
| [websocket.md](websocket.md)         | WebSocket `Packet`、命令、批量通知/ACK、Agent/Bot 流、重连 |
| [bot-protocol.md](bot-protocol.md)   | External Bot Protocol v1（稳定协议）                       |
| [metrics.md](metrics.md)             | 关键 Prometheus 指标与建议告警                             |

生成物：

- [openapi.yaml](../../openapi.yaml) — 由 `make api` 从 proto 生成，只覆盖 proto 定义的 HTTP 路由。
- [api/im/v1/packet.proto](../../api/im/v1/packet.proto) — WebSocket `Packet` 定义。
- [internal/conf/conf.proto](../../internal/conf/conf.proto) — 配置 schema。

不要手工编辑 `openapi.yaml`。手写路由（文件、bot runtime、admin gateways、health/metrics/pprof/ws）记录在 [http-api.md](http-api.md)。
