# Reference-to-AxonRT Module Mapping & Clean-Room Checklist

本参考表用于在使用 `designing-cleanroom-architecture` 与 `auditing-sdk-parity-and-resilience` 时，
将双参考基线 **`../zkos-sdk/`** 与 **`../diagsdk/gos/`**（`gos_sdk`）中的文档、头文件与配置能力与 `axon_rt` 洁净室目标模块一一对应。
所有功能设计均须同时核对双参考基线，**严禁未经用户批准随意删减能力**。

## 1. 双参考基线模块职责映射表

| `zkos-sdk` 参考源 | `diagsdk/gos`（`gos_sdk`）参考源 | 核心参考概念 / 能力（不得随意删减） | AxonRT 目标模块 | C++ 命名空间 | 建议实现阶段 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `docs/详细设计.md` §4.1 OSAL | `docs/03_middleware_and_foundation.md`、`sdk/headers/dra/core/` | 线程、锁、共享内存、文件系统、Socket 跨 OS 封装 | `modules/core/osal` | `axon::osal` | Phase 1 |
| `docs/详细设计.md` §4.2–4.4 基础类型与容器 | `sdk/headers/dra/core/`、`sdk/headers/ara/utils/` | `Result`/错误域、静态容器、基础工具 | `modules/core/base` | `axon::core` | Phase 1 |
| `docs/详细设计.md` §4.5–4.6 IO / 线程池 / 定时器 | `docs/03_middleware_and_foundation.md` | Reactor 事件循环、线程池、定时器、公平调度 | `modules/core/io` | `axon::io` | Phase 1 |
| `docs/详细设计.md` §5 序列化层、`files/include/zmsg/` | `sdk/headers/dra/com/dra_com/serialize/` | 编译期反射 + 紧凑二进制 / SOME/IP 线格式序列化 | `modules/serialization` | `axon::serde` | Phase 2 |
| `docs/详细设计.md` §6 通信层、`files/include/comm/`（`option.h` / `monitor.h` / `metric_types.h`） | `docs/01_architecture_and_framework.md`、`sdk/headers/ara/com/`（`e2e`/`e2exf`/`crc`）、`sdk/config/gos_config.json` | 统一 Simple/Advanced API、多传输后端（SHM/Iceoryx/SOMEIP/DDS/ZMQ/TCP）、按服务/主题可配容量、背压流控（`QueueFullPolicy`）、细分 Monitor 水位与分因失败指标、E2E 保护 | `modules/comm` | `axon::comm` | Phase 2 |
| `docs/详细设计.md` §7.1–7.2 SOA 与应用框架 | `docs/01_architecture_and_framework.md`、`sdk/headers/ara/com/internal/{proxy,skeleton}/`、`sdk/config/*/` | Proxy/Skeleton、服务发现与预热、ServiceManager、分服务配置 Manifest、应用生命周期与降级状态机 | `modules/soa` | `axon::soa` | Phase 3 |
| `files/include/diag_util/`、`files/include/uds_adapter/`、`files/include/dm-api/` | `docs/02_diagnostic_subsystem.md`、`sdk/headers/ara/diag/`（`diagnostic_client`/`sovd`/`uds_transport`）、`sdk/headers/UdsMiddleware/`、`sdk/dm_config/` | 诊断客户端/服务端、UDS 传输适配、SOVD 接口、DTC/DID/Routine 管理与诊断配置 | `modules/platform/diag`（规划） | `axon::diag` | Phase 4 |
| `files/include/persist/`、`files/include/PersistencyWrapper/` | `sdk/headers/ara/per/`（`storage/file`/`storage/keyvalue`） | Key-Value 存储、文件持久化、冗余校验与回滚 | `modules/platform/persist`（规划） | `axon::per` | Phase 4 |
| `docs/详细设计.md` §8.1 数据采集 | — | 时序数据环形缓存、压缩、异步落盘 | `modules/platform/datacollect` | `axon::dc` | Phase 4 |
| `docs/详细设计.md` §8.2 日志服务 | `sdk/headers/ara/log/` | 结构化日志客户端、分级过滤与 DLT 网关适配 | `modules/platform/log` | `axon::log` | Phase 4 |
| `docs/详细设计.md` §8.3 身份鉴权 | `docs/01_architecture_and_framework.md` | 跨进程令牌签发、服务调用权限校验与访问控制 | `modules/platform/iam` | `axon::iam` | Phase 4 |
| `docs/详细设计.md` §8.4 时间同步 | — | gPTP / 时钟同步客户端 | `modules/platform/tsync` | `axon::tsync` | Phase 4 |
| `docs/详细设计.md` §8.5 版本管理 | `sdk/headers/dra/core/dra/core/gosversion_config.h` | 组件版本注册、配置版本校验与查询 | `modules/platform/vm` | `axon::vm` | Phase 4 |
| `docs/详细设计.md` §9 HAL / 算法 | `sdk/headers/iplm/` | OTA A/B 槽、存储、网络路由/防火墙、CRC/加密算法 | `modules/hal` | `axon::hal` | Phase 5 |

## 2. Clean-Room 审查清单

在提交任何架构设计或代码前，必须逐项确认：

- [ ] 未使用原厂前缀或商标（如 `zkos`、`zeekr`、`zkac`、`zmsg`、`zmessage`、`zkrt`、`ara::`、`dra::`、`gos_`）。
- [ ] 未复制任何原厂头文件、枚举值定义、宏名称或专有 JSON Schema 字段名。
- [ ] 环境变量统一以 `AXON_` 开头（如 `AXON_ROOT_PATH`、`AXON_ECU_NAME`、`AXON_CONFIG_DIR`）。
- [ ] 第三方开源库（如 `vsomeip`、`iceoryx`、`Fast-DDS`、`ZeroMQ`、`DLT`、`fmt`、`zstd`）仅通过可选插件/适配器接入，不污染 `axon::` 核心公开头文件。
- [ ] 已对照上述双参考基线完成《参考基线能力对照矩阵》，无未经用户书面批准的功能删减。
