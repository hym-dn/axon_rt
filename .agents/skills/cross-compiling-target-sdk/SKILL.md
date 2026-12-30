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

1. **选择目标平台 Profile 与统一构建目录隔离**：
   - 参考 [assets/](assets/) 中的模板（ARM64 Linux / QNX / Android NDK）或使用仓库一键交叉脚本 `tools/build_linux_aarch64.sh`，确认目标架构、编译器版本、Sysroot / NDK / QNX SDP 路径以及 `compiler.cppstd=17`。
   - **构建目录统一隔离规范**：严禁将 Windows、Linux x86_64 与 ARM64 交叉产物混放，亦严禁在容器内运行 Conan 覆写宿主机根目录的 `CMakeUserPresets.json`（务必在 Conan 配置中传入 `tools.cmake.cmaketoolchain:user_presets=`）：
     - Windows MSVC：`build/win-x64/`（Conan 产物收拢至 `build/win-x64/conan/`）；
     - Linux AArch64：`build/linux-aarch64/<config>/`（Conan Profile 与生成器收拢至 `build/linux-aarch64/<config>/conan/`）。
2. **确认平台裁剪边界**：
   - **QNX / ARM64 Linux**：支持全量模块（含 `AXON_WITH_ICEORYX=ON`、`axon_hal` 与 `runtime/` 守护进程）。
   - **Android (AAOS / NDK)**：聚焦 SDK 客户端与通信层（`axon_base`、`axon_osal`、`axon_io`、`axon_serde`、`axon_comm`、`axon_soa`），不强求底层 `axon_hal` 与系统级守护进程。
3. **执行依赖解析与 Yocto/Sysroot 交叉链接要点**：
   - 若交叉编译器 `--print-sysroot` 为 `/not/exist`（如 Yocto `recipe-sysroot`），必须在 Conan Host Profile 中显式注入 `tools.build:sysroot`、`--sysroot=...` 编译/链接标志、`tools.gnu:host_triplet` 与 `CC`/`CXX`/`AR`/`RANLIB`/`LD`/`STRIP`。
   - 交叉链接含三方动态库（如 `iceoryx` / `acl`）的可执行文件时，须从 Conan 生成的 `conanrun.sh` 提取 `LD_LIBRARY_PATH` 并通过 `-Wl,-rpath-link,<dirs>` 传入 `CMAKE_EXE_LINKER_FLAGS` / `CMAKE_SHARED_LINKER_FLAGS`，避免 GNU `ld` 在 `--sysroot` 下丢失传递 `DT_NEEDED` 依赖。
4. **分离组装交付物**：
   - **开发面（SDK）**：对外头文件、`.so`/`.a` 导入库与 CMake/Conan 导出配置。
   - **运行面（Runtime）**：目标板运行库、守护进程可执行文件、默认配置模板（如 `runtime/configs/roudi_config.toml`）及 `AXON_*` 环境变量启动脚本。
5. **验收产物**：使用 `readelf -h` 核对 ELF 架构（如 `Machine: AArch64`），确认 0 编译告警；若容器具备 `qemu-aarch64-static`，可通过 `--run-qemu-tests` 直接验证核心单元测试。

## 红线与约束

- **禁止**在 `CMakeLists.txt` 中硬编码本机绝对路径（如 QNX SDP、NDK 或编译器路径），必须通过 Conan Profile 或环境变量注入。
- **禁止**将主机编译产物与目标板交叉编译产物混放在同一个 `build/` 目录。
- 若本机未安装对应目标工具链（如 QNX SDP / Android NDK），应如实告知用户并仅验证 Profile 配置，不得伪造交叉编译结果。

## 参考资料

- ARM64 Linux Conan Profile 模板：[assets/profile_linux_arm64](assets/profile_linux_arm64)
- QNX ARM64 Conan Profile 模板：[assets/profile_qnx_arm64](assets/profile_qnx_arm64)
- Android NDK (AAOS) Conan Profile 模板：[assets/profile_android_arm64](assets/profile_android_arm64)
