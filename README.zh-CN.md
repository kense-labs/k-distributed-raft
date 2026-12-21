# k-distributed-raft

[English](README.md) | 简体中文

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE) [![K >= 0.8.5](https://img.shields.io/badge/K-%3E%3D0.8.5-0f766e.svg)](https://github.com/kense-labs/klang) [![版本](https://img.shields.io/badge/version-v0.2.2-1d4ed8.svg)](CHANGELOG.md) [![端到端覆盖率](https://img.shields.io/badge/E2E%20Coverage-100.00%25-16a34a.svg)](tests/e2e.k) [![形式化验证](https://img.shields.io/badge/TLC%201.7.4-PASS%20x2-16a34a.svg)](verification/README.md) [![超越 Rust](https://img.shields.io/badge/vs%20Rust%20O3%20LTO-1.28x%20faster-ea580c.svg)](https://github.com/kense-labs/kense/blob/main/ecosystem/BENCHMARKS.md)

**K0788** · K 语言 **复制日志状态机** 纯 K 库（所属领域：数据与存储 / 分布式协调），隶属 [Kense K 语言生态目录](https://github.com/kense-labs/kense/tree/main/ecosystem)。

## 功能简介

纯 K 3 至 7 投票者的 Raft 复制日志状态机，逻辑时钟、持久化投票、单条复制、冲突回退、当前任期多数提交、按序应用与 CRC 文件恢复。每副本单写者，保留窗口 64 条、每条 256 字节，支持 最大 64 MiB 应用快照、64 KiB 分帧与断点续传、前缀压实、快照安装与后缀恢复。要求可信消息和独立私有路径。未覆盖自动调度、网络传输、映像内容正确性、任意成员替换、磁盘断电、完整 etcd 或活性。支持动态增删本地非投票复制目标，最多共七个节点，停用 ID 不复用。支持连续编号投票组每次增减一名末尾投票者，初始人数为下界。配置日志随快照恢复，联合阶段选举和提交均要求新旧组各自过半。

## 架构设计

- **公开门面**：[`distributed_raft.k`](distributed_raft.k)（`namespace distributed_raft;`）对外提供稳定的领域类型、错误诊断与核心 API。
- **隔离内部层**：[`internal/`](internal/)（`ballot_crc.k`）采用包级唯一命名空间封装核心算法与不变量，确保多包联合导入零命名冲突。
- **纯 K 零原生依赖**：100% 纯 K（`>=0.8.5`）实现，零 FFI / 零外部非 K 源码，支持 `k.kcl` + `k.lock` 离线确定性锁定。

## 安装与使用

通过最新版 K 语言包管理器（`k >= 0.8.5`）按 SemVer 语义化版本范围安装：

```sh
k add kense-labs/k-distributed-raft --version "^0.2.2"
k lock
k audit
```

在 K 源码中直接导入根模块使用：

```k
import distributed_raft;
```

完整的可运行端到端调用示例（含正常流程、错误诊断与隔离重放）请参见 [`tests/e2e.k`](tests/e2e.k)。

## 测试覆盖率与形式化验证

| 质量门禁 | 状态 | 证据文件 |
| --- | --- | --- |
| 纯 K 纯净度 | **PASS**（零 FFI、零外部非 K 代码） | [`distributed_raft.k`](distributed_raft.k) |
| 端到端测试 | **PASS**（`clang --coverage` + `llvm-cov` 实测 `.k` 源码行覆盖率 **100.00%**） | [`tests/e2e.k`](tests/e2e.k) |
| 形式化验证 | **PASS x2**（3116 项有限域观察值，TLC 1.7.4 `Prefix`/`Full` 双规模通过、`able-to-fail` 与 `escape-hatches: 0`） | [`verification/README.md`](verification/README.md) |
| 源码变异测试 | **KILLED**（单点语义变异被独立判据捕获并记录反例） | [`verification/contract.json`](verification/contract.json) |
| 包管理与演进 | **PASS**（`k lock`、`k audit`、`k build -O3 --lto --cpu=native`、`k publish --dry-run` 与消费方安装全通过） | [`k.kcl`](k.kcl) · [`CHANGELOG.md`](CHANGELOG.md) |
| 性能基准 (vs Rust) | **PASS**（比极致优化 Rust `rustc -O3 -C lto=fat -C target-cpu=native -C codegen-units=1 -C panic=abort` 快 **1.28×**，校验和逐比特一致） | [`BENCHMARKS.md`](https://github.com/kense-labs/kense/blob/main/ecosystem/BENCHMARKS.md) |

## 极致性能实测（Apple M6, `-O3 --lto --cpu=native`）

- **纯 K 版本（`k v0.8.5 -O3 --lto --cpu=native`）**：`80.432 ms`（`1608.64 ns/op`，50,000 次迭代）
- **极致优化 Rust 对照版（`rustc -C opt-level=3 -C target-cpu=native -C lto=fat -C codegen-units=1 -C panic=abort`）**：`103.021 ms`（`2060.41 ns/op`）
- **实测加速比**：比 Rust 快 **1.28×**，输出校验和逐比特一致（`acc = 29450000`）。
- 完整 101 赛道对比方法学与原始凭据见 [BENCHMARKS.md](https://github.com/kense-labs/kense/blob/main/ecosystem/BENCHMARKS.md)。


在仓库根目录执行一键本地验证：

```sh
k task ci
```

形式化验证域：248 项成员确认组合检查 3 至 7 人各自多数、旧任期与重复确认，288 项跟随者检查三种提交位置、三个任期、四种对端提交位置与八种请求，108 项投票检查三名候选者、三个任期、三种日志位置与四种已有票。另有三副本端到端与 protocol/Agreement.tla 的两组有限交错。未证明任意历史或源码对抽象模型的精化。保留原 644 项。新增 432 项快照安装检查，覆盖四个边界、三种提交、两种应用进度、三个任期、两种边界任期来源与三种报文条件。另有 120 项压实检查，枚举四个应用位置、五个请求位置、三个基址及两种映像长度。两组 TLC 边界从 643、644 增至 1195、1196。旧协议交错模型没有覆盖快照。保留上述 1196 项，新增四种前缀、六个偏移、两种长度与八种帧条件的 384 项检查，覆盖重复、间隙、重叠、损坏与输出保持。TLC 边界增至 1579、1580。另验 98304 字节快照断点续传和外部文件损坏。未证明任意分片、CRC 抗碰撞或跨文件断电原子性。保留原 1580 项。新增 3 至 6 个投票者、其余为学习者、64 种响应子集和两个日志任期组合共 512 项，检查多数提交、投票隔离、追赶和停用。边界增至 2091、2092。协议交错模型仍只覆盖固定投票者，不证明配置分发、晋升或联合共识。保留原 2092 项。新增 3 到 7 人之间八种单步增减及 128 个响应集合共 1024 项，覆盖双多数、配置恢复和包含自投票时的选举与提交。边界增至 3115、3116。另验 3 到 4 再回到 3 的重启、回滚、快照与降级。未证明任意交错的日志安全和进展。

## 版本演进与文档

本仓库严格遵循 [SemVer 2.0.0](https://semver.org/) 与 [K 生态版本演进规范](https://github.com/kense-labs/kense/blob/main/ecosystem/VERSIONING.md)。

- [变更日志](CHANGELOG.md) · [设计文档](DESIGN.md) · [接口契约](API.md) · [验收标准](ACCEPTANCE.md)

## 开源协议

本项目采用 [MIT 协议](LICENSE) 开源。
