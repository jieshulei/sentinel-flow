# Sentinel Flow

定时索引任务漏报后，如何还原系统当时知道什么？收件端已经接收告警，发送进程却在写回执前退出，重启后该不该再发？Sentinel Flow 用一段合成的文档索引同步任务复现这两个问题。

## 我的贡献

我从 2026 年 7 月开始迭代的个人系统中选出通知投递、Worker 接管和首判账本，把它们放进一个用合成数据就能检查的场景。我定了首版边界和验收条件，并把 Claude 的源码复核带回实施过程，把「领取后退出」细化成「收件端已提交，发送端未写回执」的测试。

Codex 负责代码提取、适配和回归验证。[两段 AI 协作案例](docs/AI_DEVELOPMENT.md)记录我如何确认实施方、转交明确范围的修复，以及不同 AI 对话如何用反例退回和复验候选。

## 本地复现

需要 Python 3.11 或更新版本，以及随 Python 提供的 SQLite 3.35 或更新版本。运行和测试只使用标准库。在仓库根目录执行以下命令。Windows 上也可以用 `py -3.11` 启动已安装的 Python 3.11。

~~~sh
python -B -m sentinel_flow demo --db runs/index-demo.sqlite3
python -B -m sentinel_flow inspect --db runs/index-demo.sqlite3
python -B -m unittest discover -s tests -v
~~~

再次演示时换一个新的 `--db` 文件名。对已有账本使用 `inspect`，它会先重算并核对首判，再输出 JSON。

| 合成时点（UTC） | 可以核对的结果 |
|---|---|
| **10:00 漏报** | 截止时只写一条 `unknown` 首判，并在同一事务入队一条告警。 |
| **Worker A 退出，B 接管** | A 在模拟收件端提交后、写回执前退出。B 等租约到期后用同一键重投。告警为 `delivered`，有两次尝试，收件端只有一条记录。 |
| **10:00 迟到与补数** | 同内容重报写入零条。独立合成档案核验通过后，10:00 的首判仍为 `unknown`。10:01 首判为 `healthy`，用核验计数 124 与当前计数 130 算出增量 6。 |
| **10:02 非幂等回执未知** | Worker C 在同一个故障点退出。Worker D 接任后没有重复派发。告警为 `delivery_unknown`，只有一次尝试，模拟收件端有一条记录。 |

检查结果时，先看 `first_decisions` 里 10:00 的 `unknown` 和 10:01 的 `delta=6`，再按告警键对照 `outbox`、`attempts` 和 `simulated_receiver`。收件端记录是演示中的独立观察点，发送端只根据回执判断是否投递成功。两个发送子进程会在指定故障点退出，主命令接着推进合成时钟。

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

Worker 代际约束领取资格，消息令牌和有效期约束结果写回。租约换手时，上一任可能已经发出请求。支持幂等的收件端用同一键返回同一张回执，非幂等渠道用持久占位阻止接管者重发。时点、状态转换和提取来源见[实现说明](docs/architecture.md)。

## 验证范围与许可

验证范围是单机 SQLite、合成输入和模拟收件端。仓库中的代码、文档和合成示例采用 [MIT 许可证](LICENSE)。
