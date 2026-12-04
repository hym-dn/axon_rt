---
name: benchmarking-and-stress-testing
description: >-
  设计并执行 AxonRT 的性能基准测试、零拷贝吞吐与 P99/P999 延迟评估、
  多线程稳定性压测以及 ASan/TSan/UBSan 内存与并发检测。当需要评估通信层
  性能、排查内存泄漏/数据竞争、验证长稳压测或对比版本性能回归时使用本技能。
---

# AxonRT 性能基准与稳定性压测

## 快速开始

功能单元测试通过仅代表逻辑正确；车载中间件进入量产前必须通过**延迟、吞吐、并发竞争与内存泄漏**四项量化门禁。详细指标定义与压测矩阵见 [references/benchmark-matrix.md](references/benchmark-matrix.md)。

## 执行步骤

1. **明确测试目标与场景**：确定待测层级（序列化编解码 / SHM 零拷贝 / SOME/IP / RPC 往返 / 日志吞吐）及关键负载规格（如 64B、1KB、64KB、1MB）。
2. **固定测试环境**：记录主机/目标板 CPU、编译模式（必须为 `Release` 或 `RelWithDebInfo`）、线程绑定策略与预热轮次（Warm-up），避免 Debug 模式数据失真。
3. **执行性能基准测试**：采集并汇报 **P50 / P99 / P999 延迟**、**吞吐量（msg/s 与 MB/s）**、**CPU 占用**与**热路径堆分配次数（目标为 0）**。
4. **执行 Sanitizer 与稳定性压测**：
   - 使用 ASan + UBSan 检查越界、悬垂指针与未定义行为。
   - 使用 TSan 检查多线程并发数据竞争与锁序异常。
   - 运行高频启停与长时间满载压测，监控 RSS 内存与 FD 句柄数是否持续增长。
5. **输出量化报告**：与上一基线对比，明确标注是否存在性能回归或资源泄漏。

## 红线与约束

- **禁止**使用 `Debug` 构建产物的数据作为性能基准结论。
- **禁止**只汇报平均延迟（Mean）而忽略尾延迟（P99 / P999），车载实时场景尾延迟抖动是核心风险。
- 若当前环境（如 Windows MSVC）不支持某项 Sanitizer（如 TSan），应明确标注并建议在 Linux CI 中补跑，禁止跳过说明。

## 参考资料

- 车载中间件性能指标与稳定性压测矩阵：[references/benchmark-matrix.md](references/benchmark-matrix.md)
