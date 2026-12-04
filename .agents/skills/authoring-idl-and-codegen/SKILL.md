---
name: authoring-idl-and-codegen
description: >-
  定义和维护 AxonRT SOA 服务接口（IDL）、驱动 tools/ 代码生成器产出强类型
  Proxy/Skeleton 与序列化代码，并校验服务接口的前向与后向兼容性。当需要新增
  SOA 服务接口、修改 Method/Event/Field 定义或维护代码生成工具时使用本技能。
---

# AxonRT 接口定义（IDL）与代码生成

## 快速开始

车载 SOA 中间件遵循**接口先行（Contract-First）**：先编写或评审 IDL 接口定义，再生成强类型 C++17 `Proxy`、`Skeleton` 与 `axon::serde` 编解码代码，避免手写样板代码导致协议错位。

## 执行步骤

1. **编写或更新 IDL 接口**：
   - 明确 Service 名称、主/次版本号（`Major.Minor`）、Method（同步/异步 RPC）、Event（发布订阅）与 Field（属性读写/通知）。
   - 所有字段必须使用明确的定宽基础类型或显式定义的结构体/枚举，禁止模糊长度类型。
2. **执行接口兼容性审查**：查阅 [references/idl-evolution-rules.md](references/idl-evolution-rules.md)，确认变更未破坏同一主版本号下的线格式与二进制兼容性。
3. **生成 C++ 代码**：运行 `tools/` 下的代码生成器，将生成的头文件输出到约定目录，并确保生成代码满足 `axon::core::Result<T, ErrorCode>` 无异常契约与 `.clang-format` 风格。
4. **集成与契约测试**：在 `tests/` 中编写至少一个端到端编解码与 Mock Proxy↔Skeleton 往返测试，验证跨版本序列化一致性。

## 红线与约束

- **禁止**在已发布的主版本（`Major`）上删除字段、重排线格式字段顺序或修改已有字段的基础类型。
- **禁止**手工修改代码生成器自动产出的文件（修改必须在 IDL 或生成器模板中完成，确保可重复生成）。
- **禁止**照搬闭源原厂 `.fidl` 接口定义或专有服务 ID 分配表。

## 参考资料

- IDL 设计规范与版本演进兼容性规则：[references/idl-evolution-rules.md](references/idl-evolution-rules.md)
