---
name: verifying-axon-quality
description: >-
  通过自动化洁净室标识符扫描、Conan 2 + CMake 构建以及 CTest 单元测试，
  全面验证 AxonRT 的代码合规性与可编译性。当新增或修改模块后、准备提交
  代码前，或用户要求构建、测试、审计、校验 axon_rt 时使用本技能。
compatibility: Requires python3, conan (>=2.0), cmake (>=3.20), and ctest; optional clang-format and clang-tidy.
---

# AxonRT 构建与洁净室质量验证

## 快速开始

在 `axon_rt/` 根目录下执行洁净室扫描与 **Conan 2 + CMake** 构建测试流程：

```bash
python .agents/skills/verifying-axon-quality/scripts/check_cleanroom.py .
conan install . --build=missing -s compiler.cppstd=17
conan build . -s compiler.cppstd=17
ctest --test-dir build --output-on-failure -C Release
```

## 执行步骤

1. **洁净室合规扫描**：运行 [scripts/check_cleanroom.py](scripts/check_cleanroom.py) 扫描 `axon_rt/`，确保源码、头文件、CMake、`conanfile.py` 与文档中 0 违规。
2. **Conan 依赖与工具链生成**：执行 `conan install . --build=missing -s compiler.cppstd=17`（交叉编译目标板时附带 `-pr:h <qnx_profile>`），生成 `CMakeToolchain`、`CMakeDeps` 与 `compile_commands.json`。
3. **CMake 配置与编译**：执行 `conan build . -s compiler.cppstd=17`（或使用生成的 CMake Preset），确认所有已启用目标在高严格告警下顺利编译通过。
4. **代码格式与静态分析（车载规范门禁）**：若环境安装了 `clang-format` / `clang-tidy`，依据根目录 `.clang-format` 与 `.clang-tidy` 对 `modules/` 源码执行检查，确保符合 MISRA C++:2023 / AUTOSAR C++14 核心安全子集。
5. **运行单元测试（含热路径零堆验证）**：在 `build` 目录执行 `ctest --output-on-failure`（必要时加 `--repeat until-fail:5` 防并发偶发），并核对涉及编解码/收发/心跳/巡检的模块单测已包含 `operator new` 计数守卫的零堆断言（覆盖 `> 32B` 字符串绕过 SSO）。
6. **输出验证报告**：清晰汇总洁净室扫描结果、Conan Profile 信息、静态检查状态、热路径零堆断言覆盖情况、已构建目标及测试通过率。

## 红线与约束

- **禁止**忽略或绕过生产代码目录（`modules/`、`runtime/`、`tests/`、`cmake/`、`conanfile.py`）中的任何洁净室违规告警。
- 若当前主机缺少工具链（如 `conan`、`cmake`、编译器或 QNX SDP），应如实报告缺失项，禁止伪造构建通过结果。
- 验证过程中不得修改 `axon_rt/` 以外的任何文件。

## 参考资料

- 自动化洁净室扫描脚本：[scripts/check_cleanroom.py](scripts/check_cleanroom.py)
