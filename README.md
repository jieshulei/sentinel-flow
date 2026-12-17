# Sentinel Flow · 定时任务监控与告警恢复

[![CI](https://github.com/jieshulei/sentinel-flow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jieshulei/sentinel-flow/actions/workflows/ci.yml)

**告警已经送达，发送进程却在记下回执前崩溃。重启后，该不该再发一次？**

[**打开交互演示 →**](https://jieshulei.github.io/sentinel-flow/)　·　[运行 Python 示例](#本地复现)　·　[查看实现](docs/architecture.md)　·　[开发分工](#项目来源与我的工作)

假设知识库每分钟上报一次已索引的文档总数。到了第 10 秒还没收到报告，监控程序就把这一分钟记为「未知」，同时生成一条告警。报告可能迟到，发送进程也可能中途退出。Sentinel Flow 分开记录**当时知道什么、现在还需不需要提醒、对方是否确认收件**。

[![进程崩溃回放，发送两次，模拟收件箱只有一条记录](docs/preview.png)](https://jieshulei.github.io/sentinel-flow/)

演示使用合成报告、单机 SQLite 和模拟收件端。网页回放 Python 实际运行生成的[账本](docs/data.js)，可以逐步查看，浏览器不会外发消息。还可以[用仓库文档实际建索引、查关键词，或批量复现故障](#两项可复现实验)。

## 发送顺序会改变什么？

[**在线体验告警补发实验 →**](https://jieshulei.github.io/sentinel-flow/recovery.html) · [使用说明与实测记录](recovery_lab/README.md) · [离线页面文件](docs/recovery.html)

把发送登记放在收件提交之后，进程可能在两步之间退出。接管后再发一次，账本里只有一次发送记录，收件箱里却有两条。提前登记可以留下尝试证据，但当第一笔写入没有提交时，停止补发又会漏收。

下载或克隆仓库，在根目录执行以下命令。打开生成的 \`runs/recovery/report.html\`，选择“发送顺序”，在“提交后崩溃”和“提交前崩溃”之间切换。也可以直接用浏览器打开仓库内的 \`docs/recovery.html\`。

~~~sh
python -B -m recovery_lab --rounds 1
~~~

回放页还包含查询快照、七种补发决策的保存点试算，以及独立写锁实验。所有操作使用本地合成记录，不连接外部消息服务。原有脚本和四个故障回放继续可用。

## 四个故障，四个决定

| 场景 | 系统如何处理 | 运行结果 |
|---|---|---|
| 接收端已收件，发送进程崩溃 | 接收端支持去重，接管进程沿用原消息标识重发 | 2 次尝试，1 条收件记录 |
| 10:00 的报告迟到 | 当时的判断保持未知，核验后才允许下轮使用 | 10:01 共 130 份，减去补报的 124 份，新增 6 份 |
| 同样丢失回执，但接收端不能去重 | 发送前先登记，接管进程不自动重发 | 1 次尝试，发送端仍标记为待核对 |
| 告警排队期间报告补齐 | 首次发送前核实同一分钟的补报已通过核验 | 保留缺报历史，0 次发送 |

## 超时以后，重发还是停下？

发送端只知道没拿到回执。把故障点从接收端提交之后移到提交之前，**同一种策略的代价就变了**。[在线切换故障点](https://jieshulei.github.io/sentinel-flow/#timeouts) · [实验代码](sentinel_flow/demo/timeouts.py) · [运行记录](docs/timeouts.js)

| 处理策略 | 首次收件前超时 | 首次收件后超时 |
|---|---|---|
| 无去重，直接重发一次 | 收到 1 条 | 收到 2 条，重复 |
| 无去重，停止自动重发 | 收到 0 条，漏发 | 收到 1 条，发送端仍待核对 |
| 接收端支持去重，沿用原标识重试 | 收到 1 条 | 收到 1 条 |

每格使用独立临时库，假设第二次调用成功。收件数由实验者独立核对，发送端不能据此决定是否重试。第三行改变了接收端能力。真实渠道若没有去重或查询能力，仍需根据重复和漏发的代价选策略。

~~~sh
python -B -m sentinel_flow timeouts
~~~

[两分钟故障复盘与框架取舍](docs/architecture.md#超时故障复盘)

## 如何实现

~~~mermaid
flowchart LR
    R[每分钟的同步报告] --> D[按截止时间判断]
    D -->|同一事务| L[(首次判断与告警队列)]
    V[迟到报告经独立核验] -->|供后续判断使用| D
    L --> W[后台进程领取告警]
    V -->|首次发送前复核| W
    W -->|仍需提醒| I[模拟收件端]
    I -->|返回回执| L
~~~

- **避免记录了异常却漏掉告警。** [判断与入队](sentinel_flow/core/ledger.py)在同一笔 SQLite 事务中提交。这是事务发件箱（Transactional Outbox）的用法。
- **避免旧进程覆盖新结果。** [进程租约](sentinel_flow/core/leases.py)决定谁可以领取，[消息令牌](sentinel_flow/core/outbox.py)标识本次领取。写回时再次检查资格。8 个线程共用一个有效租约并发领取 100 条告警，测试核对了 100 个不同的消息标识。
- **区分已送达与无法确认。** [发送逻辑](sentinel_flow/core/delivery.py)按接收端能力决定是否重试。[演示](sentinel_flow/demo/index_sync.py)让两个真实子进程分别在模拟收件事务提交后退出，再由其他 Worker 接管。

## 本地复现

需要 Python 3.11+ 和 SQLite 3.35+。演示与测试只用标准库，无需密钥。克隆仓库后，在根目录执行以下命令。Windows 可将 python 换成 py -3.11。

~~~sh
python -B -m sentinel_flow demo --db runs/index-demo.sqlite3
~~~

输出末尾列出三条告警。10:01 正常恢复，没有生成告警。

~~~text
Slot   Delivery             Attempts   Inbox
10:00  delivered                   2       1
10:02  delivery_unknown            1       1
10:03  superseded                  0       0
~~~

再次演示请使用新文件名。以下命令分别核对已有账本、运行全部测试。

~~~sh
python -B -m sentinel_flow inspect --db runs/index-demo.sqlite3
python -B -m unittest discover -s tests -v
~~~

## 两项可复现实验

**用真实文档产生报告。** 用 SQLite FTS5 在内存中分两批索引本仓库的 3 份 Markdown，搜索“幂等键”命中 `architecture.md`。第一批的 2 份文档计数故意晚报，核对文件快照后取消尚未发出的告警。第二批共 3 份，新增 1 份。索引和检索真实执行，报告时点由演示时钟驱动。

~~~sh
python -B -m sentinel_flow index --source docs --query 幂等键 --db runs/docs.sqlite3
python -B -m sentinel_flow inspect --db runs/docs.sqlite3
~~~

仅 `index` 需要 SQLite 支持 [FTS5 trigram](https://www.sqlite.org/fts5.html#the_trigram_tokenizer)。也可传入自己的小目录。只读取该层的 UTF-8 Markdown 常规文件，至少 2 份，搜索短语至少 3 个字符。终端返回命中的文件名，监控库不保存正文、文件名或查询。

**并发注入混合故障。** 每轮 8 个线程共享一个有效 Worker 身份，竞争 100 条告警。首轮领取后让租约到期，下一位 Worker 再处理符合条件的消息。5 轮共 500 条，逐条比对状态、尝试次数和模拟收件数。

~~~sh
python -B -m sentinel_flow stress --rounds 5
~~~

| 故障 | 告警数 | 发送尝试 | 模拟收件 | 最终处理 |
|---|---:|---:|---:|---|
| 支持去重，收件后超时 | 125 | 250 | 125 | 同键重试后确认 |
| 不支持去重，收件后超时 | 125 | 125 | 125 | 待核对 |
| 领取后中断，报告已补齐 | 125 | 0 | 0 | 取消过时提醒 |
| 领取后中断，仍然缺报 | 125 | 125 | 125 | 接管后发送 |

[实验回执](docs/results.js) · [故障注入与逐条校验](sentinel_flow/demo/stress.py) · [网页数据回归测试](tests/test_experiments.py)

## 项目来源与我的工作

我在开发个人行情监控系统时，需要事后解释一条提醒为什么会出现。后来补齐的数据可以帮助恢复计算，却不能反过来证明当时就有足够的信息。为让其他人不用接入原系统也能复现，我选取了历史判断、任务接管和告警投递三个环节，用文档计数替代原始业务输入。

我确定了公开范围和验收条件，并根据 Claude 的源码复核，把「进程领取任务后退出」细化为「收件端已提交，发送端还没写回执」。前者检查能否接管，后者才能暴露重复发送风险。Codex 负责代码提取、适配、演示页和自动化验证。[两次原项目的 AI 协作记录](docs/AI_DEVELOPMENT.md)列出了各方实际分工。

[架构与取舍](docs/architecture.md) · [持续集成](https://github.com/jieshulei/sentinel-flow/actions) · [MIT 许可](LICENSE)

验证仅覆盖本地合成任务。并发测试检查领取正确性，不代表生产吞吐量。真实渠道能否去重、实际送达情况和多机部署需要单独验证。
