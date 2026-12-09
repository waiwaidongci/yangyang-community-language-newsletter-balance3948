# 社区多语公告的分语种可读稿的操作演示

在工程根目录对新库运行 `python3 -m service --db state/demo.sqlite3 demo`。输出逐步列出结构化响应。使用 `python3 -m service actions` 获取其余操作，`balance-newsletter-editions` 是一个可单独调用的业务入口。按下表准备前置状态后，再执行该动作。

| 步骤 | 动作 | 核对字段或状态 |
| --- | --- | --- |
| 1 | `stage-community-news` | `accepted` |
| 2 | `publish-newsletter-input` | `version` |
| 3 | `record-translation-clearance` | `event` |
| 4 | `balance-newsletter-editions` | `status`、`version` |
| 5 | `open-newsletter-layout` | `state`、`sequence` |
| 6 | `record-translation-clearance` | `event` |
| 7 | `recheck-proposal` | `validity` |
| 8 | `review-newsletter-layout` | HTTP 409 |
| 9 | `balance-newsletter-editions` | `status` |
| 10 | `record-translation-clearance` | `event` |
| 11 | `balance-newsletter-editions` | `status` |
| 12 | `open-newsletter-layout` | `state` |
| 13 | `review-newsletter-layout` | `state`、`sequence` |
| 14 | `review-newsletter-layout` | `state`、`sequence` |

## 取消回读演示

对新库运行 `python3 -m service --db state/readback.sqlite3 demo --scenario fixtures/cancel-readback.json`。该 14 步脚本在窗口开始 600 秒后取消已审批的 `rb-main-review`，随后核对：`inspect-cancel-readback` 按原单返回 `[start_at, 取消时刻)` 的 `used` 保留段与 `[取消时刻, end_at)` 的 `released` 尾段；尾段计划 `rb-tail` 可打开并审批通过；与已用前缀重叠的 `rb-overlap` 计划得到 `no_match`。整窗回读的 `busy_seconds + free_seconds` 等于窗口长度，分段查询之和与整窗一致。
