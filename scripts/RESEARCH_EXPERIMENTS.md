# ETF 补证、决策对照和前向账户

从仓库根目录运行。三项实验独立；私有目录不要指向 `data/`、既有前向实验或另一轮实验。模型与搜索的实际运行需要现有网关配置，离线重放和打分不需要。

## 1. 同一首审，比较两种补证

日常启动 `python run_discussion.py` 默认使用 `etf_question_resolution_v1`。需要做配对评估时，设置 `etf_evidence_capture_dir` 为新的绝对路径，即可捕获 ETF 自然首审的 `request_evidence`，作为两组的共同输入。

在观察开始前准备 `design.json`，用实际未来时间、已覆盖的交易所日历、绝对路径替换示例占位符：

```json
{
  "start": "<带时区的未来 ISO 时间>",
  "spool": "<etf_evidence_capture_dir>",
  "rubric": "按首个原始问题核验主体、截止日、单位、比较基准和原件；仅部分子问有答案不算整题答对。",
  "limits": {"input_bytes": 160000, "output_tokens": 4000, "seconds": 300,
             "http_requests": 24, "max_estimated_usd": 0.30}
}
```

```sh
python -m scripts.run_etf_evidence_pair run --design design.json --out "$RUN"
python -m scripts.run_etf_evidence_pair replay --manifest "$RUN/$CASE/manifest.json" --offline
python -m scripts.run_etf_evidence_pair score --run "$RUN" --labels labels.jsonl
```

第一条命令注册设计并处理当前已有输入。捕获期间重复执行同一命令，及时处理新事件；超过窗口的任务计失败。每个 arm 的数据库、模型收据和检索收据都在 `$RUN/$CASE/{control,candidate}`。中断的付费任务保留现场。`max_estimated_usd` 是按配置费率的保守预留，不是网关确认账单。ETF 事实适配器只支持已实现的字段和来源布局，未识别的基金披露、指数表格或比较口径保留未知。

发给评审者的是 `blind_packets.jsonl`，不要发送 `mapping.json`。每个案例写一行标签：`case_id` 及 `arms.X`、`arms.Y`；两者各包含 `correct, false_confirmation, critical_error, proper_unknown, used_in_review` 五个布尔值和原件复核理由 `reason`。20 个去重事件或 20 个交易日截止。不满 20 个时只报告样本不足。初筛通过也不会修改主策略。

第 3 版盲审包把两组输出统一为陈述、引文和终审意见，并列出各组处理的原问题。评审按冻结的首题给分，选答其他题时保留实际答案。已有实验目录重新执行 `run` 即可用已封存的结果导出新版评审包。

## 2. 同一提案和资料，比较委员会与单研究员

设置 `model_collaboration.decision_comparison_capture_dir` 捕获讨论前的资料、账户和政策；也可按 `services/decision_comparison.py::freeze_input` 的参数格式提供开发样本。每个输入使用独立的输出目录：

```sh
python -m scripts.run_decision_pair --input "$SPOOL/$CASE.json" --out "$PAIR/$CASE"
```

`comparison.json` 记录各方意见、各自预检、模型用量、耗时和差异。一个模型失败时本例仍有记录，`comparable=false`。单研究员没有委员会票数。筛选参考价只能做费用和整手预检。

## 3. 独立模拟账户

```sh
python -m scripts.run_research_forward init --out "$BOOKS"
python -m scripts.run_research_forward observe --out "$BOOKS" --input "$SPOOL/forward_events/$CASE.json"
python -m scripts.run_research_forward tick --out "$BOOKS"
```

先注册，再接收自然事件；超过 120 秒的旧事件不能启动前向判断。`tick` 是单次观察，按运行窗口定期调用，负责持仓维护、待执行意图、宽基基准和估值。委员会、单研究员及压力账户分别看自己的持仓。`observe` 先持久化各臂意图，再共享新报价。若在所有意图持久化后中断，可运行 `recover --out "$BOOKS"`，恢复时重新取价；更早中断保留现场，不重放原价。`account_marks/` 按受控行情记录各账户扣费后累计净收益；估值缺失记 null。`sessions/` 是按共同收盘估值口径的诊断产物。
