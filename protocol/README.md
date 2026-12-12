# 跨任期提交一致性

[协议模型](Agreement.tla)独立枚举三节点、单个逻辑位置的事件交错。每任期固定一个不同候选者，投票者只接受不落后的候选者，需多数票才能本地存储。复制可延迟，持久化确认按成员集合去重，允许旧任期提交消息迟到。Agreement 要求不能决定两个不同的值，NoFuture 要求日志任期不超过本地任期。

| 任期上限 | 生成状态 | 不同状态 | 剩余 | 深度 |
| --- | ---: | ---: | ---: | ---: |
| 2 | 1215 | 397 | 0 | 14 |
| 3 | 16528 | 4886 | 0 | 20 |

在副本中将 Grant 的日志新旧条件改为 TRUE，两个任期内即出现[反例](counterexample.txt)。候选者 2 尚无已提交的值 1，却能获得节点 1 的投票，最后决定了值 2。

从仓库根目录运行，TLA2TOOLS_JAR 指向本地工具包。

~~~sh
tmp=$(mktemp -d)
cp protocol/Agreement.tla protocol/T?.cfg "$tmp/"
cd "$tmp"
for t in 2 3; do
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -config "T$t.cfg" Agreement
done
sed 's/slot\[i\] <= slot\[t\]/TRUE/' Agreement.tla > changed
mv changed Agreement.tla
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -config T2.cfg Agreement
~~~

最后一次运行预期报告 Agreement 违反。模型将保留旧值并提交本任期新记录抽象为将旧值带入新任期，未模拟多位置日志、同一任期多个候选者、磁盘实现、成员变更或活性。没有建立 K 源码与该抽象模型间的精化证明。实际 K 行为另见[有限域验证](../verification/README.md)。
