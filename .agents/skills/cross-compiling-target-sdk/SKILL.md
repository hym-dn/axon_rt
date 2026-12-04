---
name: cross-compiling-target-sdk
description: >-
  管理 AxonRT 面向 ARM64 Linux、QNX（如高通 SA8295）及 Android NDK（AAOS 座舱）的
  Conan 2 交叉编译 Profile、工具链配置以及开发面 SDK 与目标板 Runtime 镜像打包。
  当需要交叉编译、配置目标平台 Profile、适配跨 OS 构建或打包发布 SDK/Runtime 时
  使用本技能。
compatibility: Requires conan (>=2.0), cmake (>=3.20), and the target cross-compilation toolchain (ARM64 GCC, QNX SDP, or Android NDK).
---

# AxonRT 跨平台交叉编译与目标包构建

## 快速开始

使用 Conan 2 的双 Profile 机制（`-pr:b` 主机构建环境 + `-pr:h` 目标板运行环境）进行交叉编译：

```bash
conan install . -pr:b default -pr:h <target_profile> --build=missing
conan build .   -pr:b default -pr:h <target_profile>
```

## 执行步骤

1. **选择目标平台 Profile**：参考 [assets/](assets/) 中的模板（ARM64 Linux / QNX / Android NDK），确认目标架构、编译器版本、Sysroot / NDK / QNX SDP 路径以及 `compiler.cppstd=17`。
2. **确认平台裁剪边界**：
   - **QNX / ARM64 Linux**：支持全量模块（含 `axon_hal` 与 `runtime/` 守护进程）。
   - **Android (AAOS / NDK)**：聚焦 SDK 客户端与通信层（`axon_base`、`axon_osal`、`axon_io`、`axon_serde`、`axon_comm`、`axon_soa`），不强求底层 `axon_hal` 与系统级守护进程。
3. **执行依赖解析与交叉编译**：运行 `conan install` 与 `conan build`，检查 `CMakeToolchain` 是否正确注入交叉编译工具链。
4. **分离组装交付物**：
   - **开发面（SDK）**：对外头文件、`.so`/`.a` 导入库与 CMake/Conan 导出配置。
   - **运行面（Runtime）**：目标板运行库、守护进程可执行文件、默认配置模板及 `AXON_*` 环境变量启动脚本。
5. **验收产物**：使用 `file` / `readelf -h`（或目标工具链对应命令）核对产物 ELF 架构与动态库依赖（无主机路径硬编码）。

## 红线与约束

- **禁止**在 `CMakeLists.txt` 中硬编码本机绝对路径（如 QNX SDP、NDK 或编译器路径），必须通过 Conan Profile 或环境变量注入。
- **禁止**将主机编译产物与目标板交叉编译产物混放在同一个 `build/` 目录。
- 若本机未安装对应目标工具链（如 QNX SDP / Android NDK），应如实告知用户并仅验证 Profile 配置，不得伪造交叉编译结果。

## 参考资料

- ARM64 Linux Conan Profile 模板：[assets/profile_linux_arm64](assets/profile_linux_arm64)
- QNX ARM64 Conan Profile 模板：[assets/profile_qnx_arm64](assets/profile_qnx_arm64)
- Android NDK (AAOS) Conan Profile 模板：[assets/profile_android_arm64](assets/profile_android_arm64)
