# Sentinel Flow

Sentinel Flow 用一段合成的文档索引同步任务演示**故障回放与可靠告警**。运行后可以查看哪一轮缺报、迟到数据何时通过核验、Worker 如何接管，以及收件端入账后回执丢失时系统如何处理。

本项目提取自 2026 年 7 月开始迭代的个人系统。首版使用 Python、SQLite 和本地模拟收件端，所有事件与时钟均由演示生成。

## 本地复现

需要 Python 3.11 或更新版本，以及随 Python 提供的 SQLite 3.35 或更新版本。运行和测试都只使用标准库。在仓库根目录执行以下命令。使用其他系统时，将 `py -3.11` 换成对应的 Python 命令。

~~~powershell
py -3.11 -B -m sentinel_flow demo --db runs/index-demo.sqlite3
py -3.11 -B -m sentinel_flow inspect --db runs/index-demo.sqlite3
py -3.11 -B -m unittest discover -s tests -v
~~~

再次演示时换一个新的 `--db` 文件名。对已有账本使用 `inspect`，它会先重算并核对首判，再输出 JSON。

| 合成时点（UTC） | 可以核对的结果 |
|---|---|
| **10:00 漏报** | 截止时只写一条 `unknown` 首判，并在同一事务入队一条告警。 |
| **Worker A 退出，B 接管** | A 在模拟收件端提交后、写回执前退出。B 等租约到期后用同一键重投。告警为 `delivered`，有两次尝试，收件端只有一条记录。 |
| **10:00 迟到与补数** | 同内容重报写入零条。独立合成档案核验通过后，10:00 的首判仍为 `unknown`。10:01 首判为 `healthy`，用核验计数 124 与当前计数 130 算出增量 6。 |
| **10:02 非幂等回执未知** | Worker C 在同一个故障点退出。Worker D 接任后没有重复派发。告警为 `delivery_unknown`，只有一次尝试，模拟收件端有一条记录。 |

`inspect` 输出六组证据。用 `first_decisions` 查每轮截止时点和判断，用 `input_events` 查到达与核验输入，用 `worker_takeovers` 查租约代际，用 `outbox`、`attempts`、`simulated_receiver` 对照队列、投递和独立收件记录。演示由两个子进程主动在指定故障点退出，主命令会继续执行。

## 两层租约与回执

~~~mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as SQLite
    participant R as 模拟收件端
    participant B as Worker B
    A->>DB: 获取 Worker 租约与代际
    A->>DB: 领取告警并取得行令牌
    A->>DB: 提交发送占位
    A->>R: 使用稳定的告警键发送
    R->>DB: 独立提交收件记录
    Note over A,DB: A 在回执写入前退出
    B->>DB: Worker 租约到期后取得新代际
    alt 收件端支持幂等
        B->>DB: 领取过期行并取得新令牌
        B->>R: 使用原告警键重投
        R-->>B: 返回已存在的回执
        B->>DB: 用新令牌提交投递结果
    else 收件端不支持幂等
        B->>DB: 略过已经占位的待核对消息
    end
~~~

Worker 代际约束领取资格，消息令牌和有效期约束结果写回。租约换手时，外部调用可能已经发生。幂等接收端用同一键折叠重投，非幂等渠道用持久占位阻止接管者重发。时点定义、状态转换和来源映射见[实现说明](docs/architecture.md)。

## AI 协作记录

[两段真实开发案例](docs/AI_DEVELOPMENT.md)保留了候选被退回的原因、复验方法和接受范围。[协作约定](docs/ai-workflow.md)说明人和 AI 如何分工、交接及验收。
