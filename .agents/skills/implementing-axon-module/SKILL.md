---
name: implementing-axon-module
description: >-
  使用 C++17/C 按车载安全规范实现 AxonRT 各分层模块，覆盖核心基础层（base/osal/io）、
  序列化层（serde）、统一通信层（comm 多传输后端）、SOA 服务框架（soa）、平台服务
  （log/datacollect/iam/tsync/vm）与硬件抽象层（hal）。当需要在 axon_rt 中编写或
  重构任意核心模块实现代码与单元测试时使用本技能。
---

# 实现 AxonRT 分层模块

## 快速开始

在编写任意模块代码前，先阅读 `docs/coding-standard.md` 与 [references/layer-contracts.md](references/layer-contracts.md)，对齐无异常 `Result<T>`、缓冲区所有权、中文 Doxygen 注释与跨层契约。

## 执行步骤

1. **核对设计与层间契约**：阅读 `axon_rt/docs/modules/<module>.md`（若尚不存在，先使用 `designing-cleanroom-architecture` 输出设计文档）以及 [references/layer-contracts.md](references/layer-contracts.md)。
2. **先定义公开接口**：
   - 将公开头文件置于 `include/axon/<module>/`，并补齐中文 Doxygen 注释。
   - 对外 API 采用无异常设计，统一返回 `[[nodiscard]] axon::core::Result<T, axon::core::ErrorCode>`。
   - 所有平台相关系统调用（Linux / QNX / Win32）必须隔离在 `axon_osal` 或 `axon_hal` 中，不得泄漏到上层。
3. **实现核心逻辑与后端适配**：
   - 实现文件放在 `src/` 下，内部头文件保持私有；`axon_osal`/`axon_hal` 按 `posix/`、`win32/` 等后端目录隔离。
   - `axon_comm` 的各类传输后端必须实现统一的 `ITransport` 抽象接口，保证上层 SOA 对传输协议无感知。
   - 保证确定性退出（RAII 资源句柄，析构前显式 `Stop()` 并安全回收工作线程）。
4. **编写单元测试**：在 `axon_rt/tests/` 中覆盖正常路径、超时/错误路径以及并发启停退出场景。
5. **执行质量校验**：调用 `verifying-axon-quality` 完成洁净室扫描、Conan + CMake 构建与 CTest 验收。

## 红线与约束

- **禁止跨 ABI 边界抛出异常**：公开 `axon::` 接口不得向外抛 C++ 异常；第三方库异常必须在适配器边界捕获并转换为 `axon::core::ErrorCode`。
- **禁止隐藏全局状态**：避免静态初始化顺序问题，显式注入 `IoContext`、`Logger` 或 `TransportRegistry`。
- **禁止反向包含上层头文件**：严格遵守 `docs/architecture.md` 的单向依赖矩阵（例如 `axon_serde` 仅依赖 `axon_base`，`axon_comm` 不得依赖 `axon_soa`）。

## 参考资料

- 各层 C++ 接口契约与错误处理规范：[references/layer-contracts.md](references/layer-contracts.md)
- 车载 C++/C 编程规范与中文 Doxygen 细则：`docs/coding-standard.md`
