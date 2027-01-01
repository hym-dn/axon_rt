---
name: verifying-axon-quality
description: >-
  通过自动化洁净室标识符扫描、车载编码红线机械扫描（100列宽/空白/禁丢弃Result/
  公开头文件Doxygen @return完整性/热路径平凡类型/零死公开类型）、Conan 2 + CMake 构建
  以及 CTest 单元测试，全面验证 AxonRT 的代码合规性与可编译性。当新增或修改模块后、
  准备提交代码前，或用户要求构建、测试、审计、校验 axon_rt 时使用本技能。
compatibility: Requires python3, conan (>=2.0), cmake (>=3.20), and ctest; optional clang-format and clang-tidy.
---

# AxonRT 构建与车载红线质量验证

## 快速开始

在 `axon_rt/` 根目录下依次执行**洁净室扫描、编码红线机械门禁、Conan 2 + CMake 构建与 CTest 验收**：

```bash
python .agents/skills/verifying-axon-quality/scripts/check_cleanroom.py .
python .agents/skills/verifying-axon-quality/scripts/check_coding_redlines.py modules/<target_module> tests/unit/<target_module>
python .agents/skills/auditing-sdk-parity-and-resilience/scripts/check_production_resilience.py modules/<target_module>
conan install . --build=missing -s compiler.cppstd=17
conan build . -s compiler.cppstd=17
ctest --test-dir build --output-on-failure -C Release
```

## 执行步骤

1. **洁净室合规扫描**：运行 [scripts/check_cleanroom.py](scripts/check_cleanroom.py) 扫描 `axon_rt/`，确保源码、头文件、CMake、`conanfile.py` 与文档中 0 原厂标识违规。
2. **车载编码红线机械扫描（强制，不依赖本机安装 `clang-format`）**：
   - 对本次新增或修改的目标模块与测试运行 [scripts/check_coding_redlines.py](scripts/check_coding_redlines.py)（**提交前必须执行 `--changed` 且结果为 0 违规**，若连带触碰旧文件存在存量红线须一并清零），机械拦截以下 7 类高频逃逸缺陷（任一违规返回非 0 退出码，必须清零）：
     1. **格式与列宽**：`.hpp` 禁用、头文件缺 `#pragma once` 或含 `using namespace`、Tab 字符、行尾空白、超 `100` 列宽、Doxygen 块内 `*` 缩进错位；
     2. **`Result` 返回值丢弃**：`modules/` 与 `runtime/` 中出现 `static_cast<void>(...)` 或 `(void)...` 强转丢弃返回值；
     3. **热路径平凡类型门禁**：`*View` / `*Slot` / `*Packet` / `*TickTask` / `*SnapshotTask` / `*SdFrame` / `*Lease` / `*LeaseRecord` / `*DispatchItem` 等热路径结构体混入 `std::string` / `std::vector` / `std::deque` / `std::function` / `std::shared_ptr` 或缺失 `static_assert(std::is_trivially_copyable_v<T>)`；
     4. **`std::function` SBO 平凡可拷贝门禁**：凡断言 `static_assert(sizeof(cb) <= sizeof(void*) * 2U)` 的热路径回调，必须紧跟 `is_trivially_copyable` 断言（防止在 `libstdc++` 下因捕获非平凡对象隐式堆分配）；
     5. **空壳公开类型拦截**：`include/axon/**` 中定义的公开 `struct` / `class` / `enum` 在 `modules/**/src/` 与 `runtime/**` 生产实现中 0 引用（仅单测引用将被直接揪出）；
     6. **全仓 Doxygen 完整性**：`modules/` 与 `runtime/` 下所有公开头文件（`include/axon/**`）及实现源码（`src/**`，含内部头文件、匿名命名空间辅助函数、`.cpp` 内定义类方法及未在头文件文档化的私有实现函数）均逐参数校验 `@file`、`@brief`、`@tparam`、逐名匹配的 `@param` 与 `@return`（支持 `--only-doxygen` 全仓快速专项扫描；若本机已安装 `doxygen`，亦可运行 `doxygen docs/Doxyfile` 或开启 `-DAXON_BUILD_DOCS=ON` 构建 `axon_docs` 目标执行 `WARN_NO_PARAMDOC=YES` + `WARN_AS_ERROR=YES` 严格门禁）；
     7. **OOM 错误码口径一致性**：生产代码中 `catch (const std::bad_alloc&)` 误返回 `kBufferTooSmall`（须统一映射为 `kInternalError`）。
3. **整模块生产韧性机械扫描（强制，严禁按单文件绕过）**：
   - 运行 `.agents/skills/auditing-sdk-parity-and-resilience/scripts/check_production_resilience.py modules/<target_module>`；**必须传整模块目录（如 `modules/comm`）**，严禁仅传单个 `.cpp` 文件以掩盖同模块兄弟后端（如 `InProc` vs `Iceoryx`）的硬编码容量、单桶丢帧或缺失降级路径问题。
   - 若本次修改了公共指标结构（如 `CommMetrics`）或传输抽象契约，必须同步核对同接口下全部兄弟实现与聚合中心（`RuntimeSnapshotHub` / `CommRuntime`）的口径恒等式。
4. **代码格式与静态分析（可选增强）**：若本机额外安装了 `clang-format` / `clang-tidy`，依据根目录 `.clang-format` 与 `.clang-tidy` 对目标模块执行二次校验。
5. **多平台 Conan + CMake 零告警编译**：在目标平台（Windows MSVC 及涉及 POSIX/Iceoryx/Linux 代码时的 Linux Docker/真机）执行 `conan install` 与 `cmake --build`（如 `tools/build_win.ps1` / `tools/build_linux_aarch64.sh`），确认 **0 Error、0 Warning**（第三方模板头在 GCC 13 `-O3` 下的已知误报仅允许在最小调用点以 `#pragma GCC diagnostic push/pop` 精准隔离，严禁全局关闭告警）。
6. **运行全量 `ctest`（含跨平台用例可见性与零堆真跑证据）**：在对应平台执行 `ctest --output-on-failure`（并发模块建议加 `--repeat until-fail:5`），**编译通过绝不等于验收通过**，必须附上全量测试通过日志；**严禁把跨平台纯逻辑用例（如配置合法性校验）放进 `#if !defined(AXON_WITH_*)` 否定宏分支**导致目标平台反而跳过编译；核对单测 `operator new` 守卫已重载全部 6 种 `new` 并用全局全线程探针以 `> 32B` 长字符串覆盖 TX + 接收/派发线程 + `EventLoop`/`ThreadPool` + `Stop()`。
7. **输出验证报告**：汇总洁净室扫描结果、`check_coding_redlines.py --changed`、`check_production_resilience.py modules/<target_module>`、各平台编译告警数、零堆单测覆盖矩阵及完整 CTest 通过率。

## 红线与约束

- **禁止**在未通过 `check_cleanroom.py`、`check_coding_redlines.py --changed` 与整模块 `check_production_resilience.py modules/<target_module>`（均 0 违规）的情况下宣告模块完成或交付人工评审。
- **禁止**将跨平台配置/逻辑测试塞入 `#if !defined(AXON_WITH_*)` 分支造成目标平台零覆盖。
- **禁止**仅提供编译通过记录而省略目标平台（特别是 Linux Docker）的实际 `ctest` 运行结果。
- **禁止**因主机未安装 `clang-format` 而跳过 100 列宽、行尾空白与 Doxygen 格式校验（必须由 `check_coding_redlines.py` 兜底）。
- 若当前主机缺少特定交叉工具链（如 QNX SDP），应如实报告缺失项，禁止伪造构建结果。

## 参考资料

- 自动化洁净室扫描脚本：[scripts/check_cleanroom.py](scripts/check_cleanroom.py)
- 车载编码红线机械门禁脚本：[scripts/check_coding_redlines.py](scripts/check_coding_redlines.py)
