# AxonRT

**AxonRT** 是一个面向智能汽车域控与嵌入式实时系统（Linux / QNX）的开源 C++ **SOA（面向服务架构）中间件平台**。

项目参考车载自适应中间件（Adaptive SOA）的工程实践，以**洁净室（Clean-Room）方式**从零设计和实现，提供从 OSAL、事件调度、编译期序列化、多传输通信总线到 SOA 服务框架与平台守护服务的完整底座。

---

## 核心架构分层

```text
┌────────────────────────────────────────────────────────────────────────────┐
│  应用层  App / SWC（HMI、智驾、车身控制、诊断、规则引擎……）                  │
├────────────────────────────────────────────────────────────────────────────┤
│  SOA 服务框架层   axon_soa (Framework / Proxy / Skeleton / ServiceManager)  │
│                   axon_app (应用执行管理 / 生命周期 / Manifest)              │
├────────────────────────────────────────────────────────────────────────────┤
│  平台服务层       axon_log (DLT/结构化日志) | axon_datacollect (时序黑匣子)  │
│                   axon_iam (身份与令牌鉴权) | axon_tsync (gPTP/时钟同步)     │
│                   axon_vm  (版本管理与回滚)                                  │
├────────────────────────────────────────────────────────────────────────────┤
│  统一通信层       axon_comm (SimpleAPI: Pub/Sub/RPC/Monitor)                │
│                   Transport 插件: SHM(零拷贝) / SOME/IP / FDBus / DDS / ZMQ / TCP │
├────────────────────────────────────────────────────────────────────────────┤
│  序列化层         axon_serde (编译期反射 + SOME/IP / 二进制线格式)           │
├────────────────────────────────────────────────────────────────────────────┤
│  核心基础层       axon_osal (Linux/QNX 抽象) | axon_base (Result/Error)     │
│                   axon_io (Reactor / ThreadPool / Timer)                    │
├────────────────────────────────────────────────────────────────────────────┤
│  硬件抽象层       axon_hal (Storage/OTA/Net/GPIO/SPI/System)                │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## 目录结构

```text
axon_rt/
├── .agents/skills/          # 遵循 Agent Skills 开放标准的 AI 协作技能库
├── AGENTS.md                # 项目级 AI 协作规范与洁净室红线
├── CMakeLists.txt           # 顶层 CMake 构建入口
├── cmake/                   # CMake 公共宏与工具链辅助模块
├── docs/                    # 架构设计、RFC 与模块详细设计文档
├── modules/                 # 一方核心库（按分层组织）
│   ├── core/                # axon_base, axon_osal, axon_io
│   ├── serialization/       # axon_serde
│   ├── comm/                # axon_comm
│   ├── soa/                 # axon_soa, axon_app
│   ├── platform/            # axon_log, axon_datacollect, axon_iam, axon_tsync, axon_vm
│   └── hal/                 # axon_hal
├── runtime/                 # 目标板运行面（守护进程与配置模板）
├── tools/                   # IDL 代码生成器与开发脚本
├── examples/                # 端到端使用示例
└── tests/                   # 集成测试与基准测试
```

---

## 命名规范

| 维度 | 约定 | 示例 |
| :--- | :--- | :--- |
| 项目名 | `AxonRT` / 仓库名 `axon_rt` | `axon_rt` |
| C++ 命名空间 | `axon::<layer>` | `axon::core`、`axon::comm`、`axon::soa` |
| 头文件路径 | `<axon/<module>/<header>.h>` | `#include <axon/core/result.h>` |
| CMake Target | `axon::<module>` | `axon::base`、`axon::comm`、`axon::soa` |
| 共享库名 | `libaxon_<module>.so` | `libaxon_comm.so` |
| 环境变量前缀 | `AXON_*` | `AXON_ROOT_PATH`、`AXON_ECU_NAME` |

---

## 快速构建（Conan 2 + CMake）

本项目采用 **Conan 2 + CMake** 管理依赖与交叉编译（支持 Linux / Windows / QNX profile）：

```bash
# 1. 安装依赖并生成 CMakeToolchain / CMakeUserPresets.json
conan install . --build=missing

# 2. 使用 Conan 生成的 Preset 配置并构建（Linux/Ninja 示例用 conan-release，MSVC 多配置用 conan-default）
cmake --preset conan-default
cmake --build --preset conan-release

# 3. 运行单元测试
ctest --preset conan-release --output-on-failure
```

也可以直接通过 Conan 一键打包验证：

```bash
conan build .
```

---

## 开源协议

本项目采用 [Apache License 2.0](LICENSE) 开源。

---

## 核心文档导航

- [架构设计总览](docs/architecture.md)：分层架构、模块职责与单向依赖规则
- [演进路线与当前进展](docs/roadmap.md)：Phase 0 ~ Phase 5 里程碑、验收标准与近期行动项
- [车载 C++/C 编程规范](docs/coding-standard.md)：AUTOSAR AP 对齐、MISRA 安全子集与中文 Doxygen 注释规范
- [Agent Skills 架构说明](docs/agent-skills.md)：AI 协作分层、9 个内置 Skill 全景与扩展规范
