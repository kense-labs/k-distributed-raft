# 复制日志状态机接口草案

建议导入名为 `distributed_raft`。以下为讨论用伪签名，未承诺 K ABI。

```text
apply_entry(input, options) -> Result
raft_diagnostic(error) -> Diagnostic
```

| 契约 | 含义 |
| --- | --- |
| 输入 | 节点事件与逻辑时钟，首个夹具使用「为复制日志状态机构造最小有效节点事件与逻辑时钟，调用 apply_entry。对照组覆盖三节点互换消息并重放最后一条」 |
| 成功 | 返回副本状态及决议，可按[验收用例](ACCEPTANCE.md)复核 |
| 失败 | 保留错误分类和出错上下文。失去所需确认时不提交结果 |
| 生命周期 | 调用方持有输入。跨调用保存的数据须显式复制或转移所有权 |
