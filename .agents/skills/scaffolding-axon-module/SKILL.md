---
name: scaffolding-axon-module
description: >-
  按项目规范为 axon_rt 一键生成新的 C++ 中间件模块骨架，包含标准目录结构、
  CMakeLists.txt、对外头文件、源文件与单元测试占位。当需要在 axon_rt 中
  新增模块、库或分层组件（如 osal、io、serde、comm、soa、log、iam、
  datacollect 或 hal）时使用本技能。
compatibility: Requires python3.
---

# 创建 AxonRT 模块骨架

## 快速开始

使用内置生成脚本在 `axon_rt/modules/` 下创建符合规范的新模块：

```bash
python .agents/skills/scaffolding-axon-module/scripts/new_module.py \
  --layer core \
  --name osal \
  --namespace axon::osal
```

## 执行步骤

1. **确认分层位置**：查阅 `docs/architecture.md`，确认目标模块所属层级（`core`、`serialization`、`comm`、`soa`、`platform` 或 `hal`），确保不破坏单向无环依赖。
2. **生成模块骨架**：运行 [scripts/new_module.py](scripts/new_module.py) 并传入 `--layer`、`--name`、`--namespace`（或参照 [assets/](assets/) 中的模板手动创建）。
3. **注册到顶层 CMake**：在 `axon_rt/CMakeLists.txt` 中按依赖顺序添加或取消注释对应的 `add_subdirectory(...)`（`core`/`platform` 层为 `modules/<layer>/<name>`，其余单模块层为 `modules/<layer>`）。
4. **添加单元测试**：在 `axon_rt/tests/unit/<layer>/<name>/` 下新增 `test_<name>.cpp`，并在 `axon_rt/tests/unit/CMakeLists.txt` 中注册测试目标与 `add_test(...)`。
5. **合规与构建验证**：执行洁净室扫描与 Conan + CMake 构建验证（见 `verifying-axon-quality`）。

## 红线与约束

- **禁止**在 `axon_rt/modules/` 之外创建核心库模块，也禁止绕过 `cmake/AxonModule.cmake` 中的 `axon_add_library(...)` 宏。
- **禁止**在模块名、头文件路径或 CMake Target 中出现原厂或闭源平台前缀（如 `zkos`、`zkac`、`zmsg`、`ara`）。
- 若待新增的模块无法归入 `docs/architecture.md` 现有分层，应先暂停并向用户确认，不要擅自新建顶层目录。

## 参考资料

- CMake 模块模板：[assets/CMakeLists.txt.tpl](assets/CMakeLists.txt.tpl)
- 对外头文件模板：[assets/module_header.h.tpl](assets/module_header.h.tpl)
- 脚手架生成脚本：[scripts/new_module.py](scripts/new_module.py)
