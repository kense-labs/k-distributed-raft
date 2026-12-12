# 有限域契约验证

- 实现提交 `ef1c8d1322d0efaf150d81fd82d81449caf1a70e`，工具 `k v0.4.1-65-gaa152f5 (runtime ad0b647c1a57)`
- [端到端程序](../tests/e2e.k) 通过。验证范围为纯 K 固定 3 至 7 成员的 Raft 复制日志状态机，逻辑时钟、持久化投票、单条复制、冲突回退、当前任期多数提交、按序应用与 CRC 文件恢复。每副本单写者，保留窗口 64 条、每条 256 字节，支持 最大 64 MiB 应用快照、64 KiB 分帧与断点续传、前缀压实、快照安装与后缀恢复。要求可信消息和独立私有路径。未覆盖自动调度、网络传输、映像内容正确性、成员变更、磁盘断电、完整 etcd 或活性。
- [独立判据及枚举](model.k) 生成 1580 个观察值，期望为真的有 300 个，为假的有 1280 个。
- 输入边界为248 项成员确认组合检查 3 至 7 人各自多数、旧任期与重复确认，288 项跟随者检查三种提交位置、三个任期、四种对端提交位置与八种请求，108 项投票检查三名候选者、三个任期、三种日志位置与四种已有票。另有三副本端到端与 protocol/Agreement.tla 的两组有限交错。未证明任意历史或源码对抽象模型的精化。保留原 644 项。新增 432 项快照安装检查，覆盖四个边界、三种提交、两种应用进度、三个任期、两种边界任期来源与三种报文条件。另有 120 项压实检查，枚举四个应用位置、五个请求位置、三个基址及两种映像长度。两组 TLC 边界从 643、644 增至 1195、1196。旧协议交错模型没有覆盖快照。保留上述 1196 项，新增四种前缀、六个偏移、两种长度与八种帧条件的 384 项检查，覆盖重复、间隙、重叠、损坏与输出保持。TLC 边界增至 1579、1580。另验 98304 字节快照断点续传和外部文件损坏。未证明任意分片、CRC 抗碰撞或跨文件断电原子性。
- 契约文件 SHA-256 为 `dab8856a2642192f2c75f5b96b1fa1279de476de4cc65cc482538201190cdec9`。

## 结果

```text
states: 3159 generated, 1580 distinct, 0 left on queue, depth 2
actions (times enabled): Done=1579 Evaluate=1579
VERDICT: PASS
states: 3161 generated, 1581 distinct, 0 left on queue, depth 2
actions (times enabled): Done=1580 Evaluate=1580
VERDICT: PASS
```

TLC 穷举前 N−1 和全部 N 个观察值。每个编号由 K 测试程序的循环确定。每行包含编号、独立预期、实际判定与后置条件。模型校验判定相符且后置条件成立。检查对象是实际 K 代码在有限域内的结果表，不覆盖未枚举输入、真实并发交错、编译器正确性或外部服务行为。

## 反例

在临时副本把 `if offset > t.data.len { return 4; }` 改为 `if offset > t.data.len { return 0; }` 后，第 1200 号观察值出现反例。预期 0，实际 1，后置条件 1。模型中反转 Observed 判断也触发 ContractHolds 违规。原始源码未被更改。

## 复核

运行 `k run tests/e2e.k` 和 `k run verification/model.k`。正式复核使用 kense 主仓库的 [验证脚本](https://github.com/kense-labs/kense/blob/main/ecosystem/verify.py) 和 dmoka/skills 的 model-check-design 工具。
