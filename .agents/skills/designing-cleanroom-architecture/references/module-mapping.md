# Reference-to-AxonRT Module Mapping & Clean-Room Checklist

本参考表用于在使用 `designing-cleanroom-architecture` 时，将 `../zkos-sdk/docs/详细设计.md` 中的章节与 `axon_rt` 的洁净室目标模块一一对应。

## 1. 模块职责映射表

| 参考章节（`zkos-sdk/docs/详细设计.md`） | 参考概念 / 能力 | AxonRT 目标模块 | C++ 命名空间 | 建议实现阶段 |
| :--- | :--- | :--- | :--- | :--- |
| §4.1 OSAL | 线程、锁、共享内存、Socket 跨 OS 封装 | `modules/core/osal` | `axon::osal` | Phase 1 |
| §4.2–4.4 基础类型与容器 | `Result`/`expected`、错误域、静态容器 | `modules/core/base` | `axon::core` | Phase 1 |
| §4.5–4.6 IO / 线程池 / 定时器 | Reactor/Asio 事件循环、线程池、定时器 | `modules/core/io` | `axon::io` | Phase 1 |
| §5 序列化层 | 编译期反射 + SOME/IP 线格式序列化 | `modules/serialization` | `axon::serde` | Phase 2 |
| §6 通信层 | 统一 SimpleAPI + 多传输后端（SHM/SOMEIP/DDS/ZMQ/TCP） | `modules/comm` | `axon::comm` | Phase 2 |
| §7.1–7.2 SOA 与应用框架 | Proxy/Skeleton、ServiceManager、应用生命周期 | `modules/soa` | `axon::soa` | Phase 3 |
| §8.1 数据采集 | 时序数据环形缓存、压缩、异步落盘 | `modules/platform/datacollect` | `axon::dc` | Phase 4 |
| §8.2 日志服务 | 结构化日志客户端 + DLT 网关适配 | `modules/platform/log` | `axon::log` | Phase 4 |
| §8.3 身份鉴权 | 跨进程令牌签发与服务调用权限校验 | `modules/platform/iam` | `axon::iam` | Phase 4 |
| §8.4 时间同步 | gPTP / 时钟同步客户端 | `modules/platform/tsync` | `axon::tsync` | Phase 4 |
| §8.5 版本管理 | 组件版本注册与查询 | `modules/platform/vm` | `axon::vm` | Phase 4 |
| §9 HAL / 算法 | OTA A/B 槽、存储、网络路由/防火墙、CRC | `modules/hal` | `axon::hal` | Phase 5 |

## 2. Clean-Room 审查清单

在提交任何架构设计或代码前，必须逐项确认：

- [ ] 未使用原厂前缀或商标（如 `zkos`、`zeekr`、`zkac`、`zmsg`、`zmessage`、`zkrt`、`ara::`）。
- [ ] 未复制任何原厂头文件、枚举值定义、宏名称或专有 JSON 字段名。
- [ ] 环境变量统一以 `AXON_` 开头（如 `AXON_ROOT_PATH`、`AXON_ECU_NAME`、`AXON_CONFIG_DIR`）。
- [ ] 第三方开源库（如 `vsomeip`、`iceoryx`、`Fast-DDS`、`ZeroMQ`、`DLT`、`fmt`、`zstd`）仅通过可选插件/适配器接入，不污染 `axon::` 核心公开头文件。
