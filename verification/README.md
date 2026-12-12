# 有限域契约验证

- 实现提交 `f9be300b90fe2de8c9b097313f5190f7d28be8fb`，工具 `k v0.4.1-65-gaa152f5 (runtime ad0b647c1a57)`
- [端到端程序](../tests/e2e.k) 通过。验证范围为纯 K 固定 3 至 7 成员的 Raft 复制日志状态机，逻辑时钟、持久化投票、单条复制、冲突回退、当前任期多数提交、按序应用与 CRC 文件恢复。每副本单写者，最多 64 条、每条 256 字节。要求可信消息和独立私有路径。未覆盖自动调度、网络传输、日志压实、成员变更、磁盘断电、完整 etcd 或活性。
- [独立判据及枚举](model.k) 生成 644 个观察值，期望为真的有 172 个，为假的有 472 个。
- 输入边界为248 项成员确认组合检查 3 至 7 人各自多数、旧任期与重复确认，288 项跟随者检查三种提交位置、三个任期、四种对端提交位置与八种请求，108 项投票检查三名候选者、三个任期、三种日志位置与四种已有票。另有三副本端到端与 protocol/Agreement.tla 的两组有限交错。未证明任意历史或源码对抽象模型的精化。
- 契约文件 SHA-256 为 `a50dc88a239409b2aa538a751c22853d70b65ad17613a87ed0a6ff70aa7b36a7`。

## 结果

```text
states: 1287 generated, 644 distinct, 0 left on queue, depth 2
actions (times enabled): Done=643 Evaluate=643
VERDICT: PASS
states: 1289 generated, 645 distinct, 0 left on queue, depth 2
actions (times enabled): Done=644 Evaluate=644
VERDICT: PASS
```

TLC 穷举前 N−1 和全部 N 个观察值。每个编号由 K 测试程序的循环确定。每行包含编号、独立预期、实际判定与后置条件。模型校验判定相符且后置条件成立。检查对象是实际 K 代码在有限域内的结果表，不覆盖未枚举输入、真实并发交错、编译器正确性或外部服务行为。

## 反例

在临时副本把 `if votes * 2 > n.voters` 改为 `if votes * 2 >= n.voters` 后，第 11 号观察值出现反例。预期 0，实际 1，后置条件 1。模型中反转 Observed 判断也触发 ContractHolds 违规。原始源码未被更改。

## 复核

运行 `k run tests/e2e.k` 和 `k run verification/model.k`。正式复核使用 kense 主仓库的 [验证脚本](https://github.com/kense-labs/kense/blob/main/ecosystem/verify.py) 和 dmoka/skills 的 model-check-design 工具。
