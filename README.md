# perps-collector

用 GitHub Actions 回补 Polymarket Perps 的公开历史行情，存进本仓库的 `data/` 目录。只读公开行情接口，不下单，不需要任何密钥。

## 拉什么

| 数据集 | 接口 | 用途 |
| --- | --- | --- |
| `klines` | `/v1/info/klines`，5 分钟 K 线 | 波动和价格路径 |
| `book_depth` | `/v1/info/book-depth`，5 分钟一档 | 价差、各 bp 范围内的挂单深度 |
| `funding` | `/v1/info/funding` | 资金费 |
| `book_sample` | `/v1/info/book-history` | 每 7 天抽一个 3 小时窗口的逐档订单簿（2 分钟一份），按给定名义精确算滑点 |

起点 2026-05-05（文档写明订单簿历史从这天开始），晚于该日上市的合约从上市时间开始。

文件：`data/<数据集>/<合约>/YYYY-MM.jsonl.gz`，每行是接口 `data` 数组里的一个原始元素，按时间升序。
另有 `data/instruments/YYYY-MM-DD.json.gz`（合约列表）和 `data/_runs/*.json`（每次运行的请求数、行数和错误）。

## 运行

- 每天 UTC 03:17 自动运行一次。已完成的月份跳过，当前月和上个月重拉。
- 也可以在 Actions 页面手动运行 `backfill`，可选只拉部分合约、部分数据集，或设请求上限做试跑。

## 已知限制

- 接口文档没有写限流规则。脚本对 429 和 5xx 退避重试，失败记入 `_runs` 的 errors。
- `book-history` 只含最优价 100 bp 以内的挂单。
- 指数价没有历史接口，这里不采。
