# AxonRT Agent Skills 架构说明

> 本文档说明 `axon_rt` 项目中 AI 协作规范（`AGENTS.md`）与模块化技能库（`.agents/skills/`）的整体架构、三层渐进披露机制、10 个内置 Skill 的职责分工及研发闭环协作方式。

---

## 1. 整体分层：全局宪章 vs 按需技能

AxonRT 将 AI 协作知识拆分为**常驻全局规则**与**按需加载技能**两层，既保证工程红线始终生效，又避免把全部流程文档一次性塞入上下文窗口：

```text
axon_rt/
├── AGENTS.md                        # 全局常驻宪章：洁净室红线、车载 C++/C 规范、Doxygen 规范、构建与提交约定
└── .agents/skills/                  # 按需加载技能库（遵循 Agent Skills 开放标准）
    └── <skill-name>/
        ├── SKILL.md                 # Level 1 (Frontmatter 元数据) + Level 2 (精简执行步骤与红线)
        ├── references/              # Level 3：详细清单、接口契约、演进规则（按需读取）
        ├── scripts/                 # Level 3：确定性自动化脚本（扫描、脚手架生成，直接执行）
        └── assets/                  # Level 3：CMake/头文件模板、Conan 交叉编译 Profile
```

### 三层渐进披露机制（Progressive Disclosure）

| 层级 | 加载时机 | 内容载体 | 设计目的 |
| :--- | :--- | :--- | :--- |
| **Level 1：发现层** | 会话启动时常驻 | `SKILL.md` 顶部 YAML Frontmatter（`name`、`description`、`compatibility`） | 用极低 Token 成本让 Agent 判断“当前任务应激活哪个技能” |
| **Level 2：执行层** | 技能被触发后按需加载 | `SKILL.md` 正文（保持精简，当前均在 32–44 行） | 提供快速开始、标准执行步骤与关键红线 |
| **Level 3：深度资源层** | 执行到对应步骤时按需读取/运行 | `references/*.md`、`scripts/*.py`、`assets/*` | 将长文档、模板与确定性检查剥离出主流程，提高执行准确率 |

---

## 2. 研发全生命周期协作全景

当前内置的 **10 个 Skill** 按软件研发闭环划分为五个阶段，彼此职责正交、上下游衔接：

```mermaid
flowchart TD
    subgraph S1["1. 导航与设计"]
        NAV["navigating-axon-architecture<br/>架构导航 / 目录归属 / 文档同步"]
        DES["designing-cleanroom-architecture<br/>双基线洁净室需求提炼 / 模块详细设计"]
        AUD["auditing-sdk-parity-and-resilience<br/>双基线功能完整性 / 生产韧性审计"]
    end

    subgraph S2["2. 脚手架与契约"]
        SCAF["scaffolding-axon-module<br/>生成模块骨架与 CMake"]
        IDL["authoring-idl-and-codegen<br/>IDL 接口定义与代码生成"]
    end

    subgraph S3["3. 核心实现"]
        IMPL["implementing-axon-module<br/>C++17/C 全分层模块实现（core / serde / comm / soa / platform / hal）"]
    end

    subgraph S4["4. 评审与质量门禁"]
        REV["reviewing-automotive-code<br/>车载级 Code Review 审计"]
        VER["verifying-axon-quality<br/>洁净室扫描 / Conan+CMake 构建 / CTest"]
    end

    subgraph S5["5. 性能与目标板交付"]
        BENCH["benchmarking-and-stress-testing<br/>P99 延迟 / 零拷贝吞吐 / Sanitizer 压测"]
        XCOMP["cross-compiling-target-sdk<br/>ARM64 Linux / QNX / Android 交叉编译与打包"]
    end

    NAV --> DES
    DES --> AUD
    AUD --> SCAF
    AUD --> IDL
    SCAF --> IMPL
    IDL --> IMPL
    IMPL --> REV
    IMPL --> AUD
    IMPL --> VER
    REV --> VER
    VER --> BENCH
    VER --> XCOMP
```

---

## 3. 内置 Skill 清单与资源映射

| 阶段 | Skill 名称 | 核心职责与典型触发场景 | 环境依赖（`compatibility`） | 附带 Level 3 资源 |
| :--- | :--- | :--- | :--- | :--- |
| **导航与设计** | `navigating-axon-architecture` | 解读目录结构与单向分层依赖、判定新文件归属；目录变更后同步维护 `README.md`、`docs/architecture.md`、`docs/roadmap.md` | 无 | 直接复用 `docs/architecture.md`、`docs/roadmap.md` |
| **导航与设计** | `designing-cleanroom-architecture` | 以两阶段洁净室隔离方式从双参考基线提炼工程需求，产出含能力对照矩阵的 `docs/modules/<module>.md` 设计文档 | 无 | `references/module-mapping.md` |
| **导航与设计 / 门禁** | `auditing-sdk-parity-and-resilience` | 对标双参考基线审计功能完整性（禁止静默删减）与生产级韧性（容量配置化、背压流控、监控水位、防队头阻塞、降级闭环） | `python3` | `references/parity-matrix-template.md`<br/>`references/production-resilience-rules.md`<br/>`scripts/check_production_resilience.py` |
| **脚手架与契约** | `scaffolding-axon-module` | 一键生成符合规范的新模块目录、`CMakeLists.txt`、中文 Doxygen 头文件模板与源文件骨架 | `python3` | `scripts/new_module.py`<br/>`assets/CMakeLists.txt.tpl`<br/>`assets/module_header.h.tpl` |
| **脚手架与契约** | `authoring-idl-and-codegen` | 遵循 Contract-First 编写/评审 SOA IDL，检查主/次版本兼容性，驱动 `tools/` 生成强类型 Proxy/Skeleton | 无 | `references/idl-evolution-rules.md` |
| **核心实现** | `implementing-axon-module` | 按 `docs/coding-standard.md`（无异常 `Result<T>`、热路径零堆分配、中文 Doxygen）实现全部分层模块（`core`/`serde`/`comm`/`soa`/`platform`/`hal`） | 无 | `references/layer-contracts.md` |
| **评审与门禁** | `reviewing-automotive-code` | 对变更集执行量产级 Code Review，按 Blocker / Warning / Suggestion 输出结构化报告 | 无 | `references/review-checklist.md` |
| **评审与门禁** | `verifying-axon-quality` | 执行洁净室标识符自动扫描、Conan 2 + CMake 构建、格式/静态分析及 CTest 单元测试验收 | `python3`, `conan >= 2.0`, `cmake >= 3.20`, `ctest`（可选 `clang-format`/`clang-tidy`） | `scripts/check_cleanroom.py` |
| **性能与交付** | `benchmarking-and-stress-testing` | 设计并执行 Release 模式基准测试（P50/P99/P999 延迟、吞吐、零堆分配）及 ASan/TSan/UBSan 长稳压测 | 无 | `references/benchmark-matrix.md` |
| **性能与交付** | `cross-compiling-target-sdk` | 管理 Conan 2 双 Profile 交叉编译（ARM64 Linux / QNX / Android NDK）与开发面 SDK / 运行面 Runtime 分离打包 | `conan >= 2.0`, `cmake >= 3.20` 及目标工具链 | `assets/profile_linux_arm64`<br/>`assets/profile_qnx_arm64`<br/>`assets/profile_android_arm64` |

---

## 4. 典型端到端协作流

### 场景 A：从零新增一个基础/平台模块（例如 `axon_osal`）

1. **`navigating-axon-architecture`**：确认模块归属 `modules/core/osal` 及单向依赖边界（仅依赖 `axon::base`）。
2. **`designing-cleanroom-architecture`**：输出洁净室详细设计文档 `docs/modules/osal.md`。
3. **`scaffolding-axon-module`**：运行 `scripts/new_module.py` 生成标准目录、`CMakeLists.txt` 与中文 Doxygen 头文件骨架。
4. **`implementing-axon-module`**：实现核心代码与单元测试，严格遵守 `docs/coding-standard.md`。
5. **`reviewing-automotive-code`**：对照 `review-checklist.md` 审计异常、内存、并发与 Doxygen 注释。
6. **`verifying-axon-quality`**：运行 `scripts/check_cleanroom.py`、Conan + CMake 编译及 CTest 回归。

### 场景 B：新增 SOA 服务并完成目标板发布验证

1. **`authoring-idl-and-codegen`**：编写 IDL 并校验版本兼容性，生成强类型 `Proxy` / `Skeleton`。
2. **`implementing-axon-module`**：实现服务端与客户端逻辑。
3. **`verifying-axon-quality`**：通过洁净室扫描、主机编译与单元测试。
4. **`benchmarking-and-stress-testing`**：在 `Release` 模式下验收尾延迟（P99/P999）与 Sanitizer 稳定性。
5. **`cross-compiling-target-sdk`**：使用目标平台 Conan Profile 交叉编译并分离打包 SDK 与 Runtime。

---

## 5. Skill 维护与扩展规范

新增或修改 `.agents/skills/` 下的技能时，须统一遵循以下约定：

1. **目录与命名**：目录名与 `SKILL.md` 的 `name` 字段必须完全一致；使用全小写字母、数字和单连字符（≤64 字符），推荐使用动名词短语（如 `verifying-axon-quality`）。
2. **Frontmatter 规范**：
   - `description`（必填，≤1024 字符）：使用第三人称陈述，明确写出**做什么（What）**与**何时触发（When）**。
   - `compatibility`（可选，≤500 字符）：若技能依赖外部 CLI 或工具链，须显式声明版本要求。
3. **保持精简与脚本化**：`SKILL.md` 正文控制在 500 行以内；长清单与规范放入 `references/`，可重复执行的校验/生成逻辑放入 `scripts/`，模板放入 `assets/`。
4. **洁净室自审**：所有技能文档与脚本同样受 `check_cleanroom.py` 约束，禁止引入外部闭源标识。
5. **跨工具路径说明**：本项目采用开放标准路径 `.agents/skills/`；若需在默认扫描 `.claude/skills/` 的客户端中使用，可通过目录软链或配置映射复用同一份技能库。
