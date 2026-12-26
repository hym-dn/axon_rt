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
conan install . --build=missing -s compiler.cppstd=17
conan build . -s compiler.cppstd=17
ctest --test-dir build --output-on-failure -C Release
```

## 执行步骤

1. **洁净室合规扫描**：运行 [scripts/check_cleanroom.py](scripts/check_cleanroom.py) 扫描 `axon_rt/`，确保源码、头文件、CMake、`conanfile.py` 与文档中 0 原厂标识违规。
2. **车载编码红线机械扫描（强制，不依赖本机安装 `clang-format`）**：
   - 对本次新增或修改的目标模块与测试运行 [scripts/check_coding_redlines.py](scripts/check_coding_redlines.py)（或传入 `--changed` 扫描 Git 变更文件），机械拦截以下 6 类高频逃逸缺陷（任一违规返回非 0 退出码，必须清零）：
     1. **格式与列宽**：`.hpp` 禁用、头文件缺 `#pragma once` 或含 `using namespace`、Tab 字符、行尾空白、超 `100` 列宽、Doxygen 块内 `*` 缩进错位；
     2. **`Result` 返回值丢弃**：`modules/` 与 `runtime/` 中出现 `static_cast<void>(...)` 或 `(void)...` 强转丢弃返回值；
     3. **热路径平凡类型门禁**：`*View` / `*Slot` / `*Packet` / `*TickTask` / `*SnapshotTask` / `*SdFrame` 等热路径结构体混入 `std::string` / `std::vector` / `std::function` / `std::shared_ptr` 或缺失 `static_assert(std::is_trivially_copyable_v<T>)`；
     4. **空壳公开类型拦截**：`include/axon/**` 中定义的公开 `struct` / `class` / `enum` 在 `modules/**/src/` 与 `runtime/**` 生产实现中 0 引用（仅单测引用将被直接揪出）；
     5. **全仓 Doxygen 完整性**：`modules/` 与 `runtime/` 下所有公开头文件（`include/axon/**`）及实现源码（`src/**`，含内部头文件、匿名命名空间辅助函数、`.cpp` 内定义类方法及未在头文件文档化的私有实现函数）均逐参数校验 `@file`、`@brief`、`@tparam`、逐名匹配的 `@param` 与 `@return`（支持 `--only-doxygen` 全仓快速专项扫描；若本机已安装 `doxygen`，亦可运行 `doxygen docs/Doxyfile` 或开启 `-DAXON_BUILD_DOCS=ON` 构建 `axon_docs` 目标执行 `WARN_NO_PARAMDOC=YES` + `WARN_AS_ERROR=YES` 严格门禁）；
     6. **OOM 错误码口径一致性**：生产代码中 `catch (const std::bad_alloc&)` 误返回 `kBufferTooSmall`（须统一映射为 `kInternalError`）。
3. **代码格式与静态分析（可选增强）**：若本机额外安装了 `clang-format` / `clang-tidy`，依据根目录 `.clang-format` 与 `.clang-tidy` 对目标模块执行二次校验。
4. **Conan + CMake 高严格告警编译**：执行 `conan install` 与 `cmake --build`（或 `tools/build_win.ps1 -RedlineTarget modules/<target_module>`），确认目标模块 0 Error、0 Warning。
5. **运行单元测试（核查全路径零堆守卫）**：执行 `ctest --output-on-failure`（并发模块建议加 `--repeat until-fail:5`），并核对单测中的 `operator new` 计数守卫已同时使用 `> 32B` 长字符串覆盖：**编解码/路由 + 稳态心跳/续租/巡检 + 查询回播 + 初始快照回调 + 状态跃迁回调**。
6. **输出验证报告**：汇总洁净室扫描结果、`check_coding_redlines.py` 5 项红线检查结果、编译告警数、零堆单测覆盖矩阵及 CTest 通过率。

## 红线与约束

- **禁止**在未通过 `check_cleanroom.py` 与 `check_coding_redlines.py`（目标模块 0 违规）的情况下宣告模块完成或交付人工评审。
- **禁止**因主机未安装 `clang-format` 而跳过 100 列宽、行尾空白与 Doxygen 格式校验（必须由 `check_coding_redlines.py` 兜底）。
- 若当前主机缺少特定交叉工具链（如 QNX SDP），应如实报告缺失项，禁止伪造构建结果。

## 参考资料

- 自动化洁净室扫描脚本：[scripts/check_cleanroom.py](scripts/check_cleanroom.py)
- 车载编码红线机械门禁脚本：[scripts/check_coding_redlines.py](scripts/check_coding_redlines.py)
