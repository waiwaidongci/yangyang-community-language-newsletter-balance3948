# HTTP 接口

| 方法 | 路径 | 响应 |
| --- | --- | --- |
| GET | /health | 数据库就绪状态与 WAL 模式 |
| GET | /v1/actions | 可执行的业务动作名 |
| POST | /v1/actions/{action} | 执行 JSON 对象并返回 result 及 replayed |
| GET | /v1/audit?limit=25 | 最近已提交动作，limit 可取 1–100 |

POST 请求使用 application/json 和固定 Content-Length，最多 256 KiB。错误返回
`{"error":{"code":"…","message":"…"}}`。400 表示请求格式错误，404 表示路由或动作
不存在，409 表示状态冲突，422 表示业务参数非法，503 表示暂时不可用。

只有明确声明可重放的动作才使用 Idempotency-Key。业务读取始终重新读取状态或权限。
审计接口只返回动作、时间和输入摘要。

## 取消回读

`POST /v1/actions/inspect-cancel-readback`（别名 `readback`、`cancel-readback`、
`inspect-cancelled-slots`、`readback-cancelled-slots`）支持两种查询：

- 按原单：`{"handoff":"first-review"}`，返回该交接单的状态、取消事件、每条原始
  claim 的 `used`（已用保留段）与 `released`（释放尾段）分区及带来源单号的
  `segments`；原审批和 `work_claims` 记录保持不变，也可用 `inspect-handoff` 查全轨迹。
- 按窗口/分段：`{"start_at":1796680600,"end_at":1796682400[,"subject":"december-round"]}`，
  返回原始有效分段 `segments`（含 `kind` 为 `booked`/`completed`/`used` 和 `handoff`
  来源）、按主体合并裁剪后的 `accounting`（`occupied` 与互补 `gaps`，以及
  `busy_seconds`/`free_seconds`，二者之和恒等于窗口秒数）和涉及的取消单 `orders`。
  空对象 `{}` 返回全量回读分区。

取消 `review-newsletter-layout`（`action:"cancel"`，带取消时刻 `at`）时由服务按
半开区间 `[start_at,end_at)` 决定分段：`at<=start_at` 整窗释放；
`start_at<at<end_at` 保留 `[start_at,at)`、释放 `[at,end_at)`；`at>=end_at`
整窗保留。`inspect-claimed-slots` 与计划/审批冲突判定读取同一有效占用集合，因此后续
计划不会与已用保留段重叠，释放尾段在边界相接时可继续排期。
