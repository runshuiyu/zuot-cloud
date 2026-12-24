# 做T助手 · GitHub Actions 云端盯盘（个人自用）

- 每个交易日（周一~周五，北京时间）09:00–14:40 每 30 分钟被 schedule 触发；
  第一个起跑的任务独占跑到 14:50，其余排队后自动秒退（concurrency 组 `zuot-gh`）。
- 盯盘逻辑与本地/云主机版一致：腾讯免费分时行情，25 秒一轮；时间窗 09:50–14:45；
  分时顶（偏离≥阈值 + RSI 超买 + 位于日内高位 + 拐头向下）/ 分时底对称；
  每只 ETF 每天顶/底各只推 1 条，只推「刚发生 ≤6 分钟」的信号，其余仅记录不推送。
- 配置（持仓、单票阈值、飞书 Webhook）放在仓库 Secret `ZUOT_CONFIG`，公开仓库里不出现。
- 手动测试：Actions → zuot-gh → Run workflow → mode=test（只发一条飞书测试消息）。
- 也可在本机/云主机直接跑：`python3 zuot.py github-run --until 14:50`。
