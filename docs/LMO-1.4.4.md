# LMO 1.4.4 安装与验证

## 安装

1. 解压 ZIP，保留旧版安装包用于回退。在 DSH 桌面端「插件 → 添加插件」选择 dsh-lmo-1.4.4.tgz，启用并刷新，检查插件版本。目标环境为 DSH 0.3.0-rc.2，兼容声明为 `>=0.2.2-rc.5 <1.0.0-0`，未来 SDK 变化仍需复测。无需 Python。
2. 在「设置 → 模型 → LMO · 模型协作」确认主模型 DeepSeek-V4.1-Flash，次模型 qwen38-fp8，两者选用同一 API 条目。建议均衡模式、常规任务自动分流开启、自适应开启、并发 2。升级保留原有自动分流开关。配置变更后测试并保存。
3. 新会话选择 LMO-1.4。设置页连通性测试不算工程派单。

## 1.4.4 对照验证

并发保持 2。在相同输入和相近负载下分别运行旧版和新版，先核对错误码、源文件位置和验证结论，再比较 elapsedMs、attempts 的主模型 inputTokens、outputTokens、缓存读写及 workers 的消耗。并行重叠时间不等同于节省时间。

均衡模式按命令与作业、源码检索、修改回执分别缓冲，每组最多 8 条，跨度最多 10 步。命令与检索至少 2 条且合计 2000 字符，修改回执至少 4 条且合计 380 字符。未达到阈值时主模型仍有原文。保守模式可关闭批量分析和折叠。

routing.buffered 统计进入缓冲区的短输出，batch_commands、batch_source、batch_changes 对应实际合并任务。items、firstStep、inputChars 和 draftChars 标明批次大小、起始步骤、输入及回传正文长度。compactedRows、savedChars 是逐请求累计折叠行项数和减少的字符数，不能直接换算成 Token 或整体净节省。原始工具结果仍在宿主历史内。

## 长任务调度

均衡和积极模式取消每轮累计派单上限。等待启动、运行中、重试中的任务占用工作名额，完成后可继续接单。默认并发 2，自适应调度仍可临时降低并发。已结束的自动任务草稿只注入一次。检查同一轮 workers 数量、spans 重叠和 routing.skipped，关注实际吞吐与取消率。115 次主模型请求不代表都需要额外分析。

## 验证

在同一会话连续完成三轮，其中一轮持续超过 3 秒。每轮结束后检查回复下方的模型耗时占比。仅调用主模型时也应显示该轮统计。

先在空白会话进行只读测试，无需指定模型。可以直接发送下面一段。

> 请用 pwsh 执行 1..100 | ForEach-Object { "module $_ build failed error E042 missing dependency libDemo" }，另用一次 pwsh 查询 PowerShell 版本，最后汇总错误码、依赖名和版本。不改文件。

期望完整长输出产生后台分析。若工具截断、改变名称或主模型提前结束，查看 skipped、events、workers.status。未结束的任务会随轮次取消。建议再跑实际的构建排查和多阶段验证。对相同输入分别用保守和均衡模式测量，尽量固定网关负载，比较多轮总耗时、错误、Token、结果正确性。短命令不要求派单。避免仅为测试重复执行发布或清理操作。

## 导出单份诊断日志

等待当前轮结束，在「设置 → 模型 → LMO · 模型协作」底部选择最近 1、7 或 30 天，点击「导出诊断日志」。默认 7 天，兼容 1.4.0 的已结束轮次。生成后点击「复制路径」，在文件资源管理器中定位文件。默认位置为用户目录下的 .dsh/profiles/desktop/lmo/exports。无需保存模型配置或运行脚本，不自动上传。多次导出会保留多份文件。

若配置页无法打开，可在解压目录打开 PowerShell 运行备用脚本

    powershell.exe -NoProfile -File .\Export-LmoDiagnostics.ps1

默认导出近 7 天的 1.4.x LMO 路由记录，生成 LMO-diagnostics-时间.json。可加 -Days 1。默认读取 DSH_PROFILE_DIR 下的 lmo，或 DSH_HOME 下的 profiles\desktop\lmo，未设置环境变量时使用用户目录下 .dsh\profiles\desktop\lmo。自定义状态目录可加 -StateDirectory "D:\路径\lmo"。如目录不可写可加 -OutputDirectory "D:\可写目录"。

只需带回检查后的 JSON。导出包含模型 ID、工具名称、会话哈希、时序、Token 和错误码，不包含对话、命令参数、工具原文、次模型正文、凭据配置或 activity.json。模型与工具名称仍可能含业务信息，传出前按组织要求检查。插件未加载、未进入 LMO、进程异常退出或磁盘写入失败时可能没有轮次文件，此时需另查宿主日志。

## 如何读日志

- routing.entry 记录入口判断。routing.steps 统计普通主模型步骤。events 记录触发工具、长度、原因、任务 ID，最多保留 300 条常规事件及派单。skipped 同时包含按步骤和按工具统计的原因，不能直接相加计算命中率。
- short 表示材料过短，sensitive 表示疑似敏感，different_endpoint 表示没有同 API 次模型，collect_unavailable 表示宿主未暴露收集工具，pressure 表示负载高，concurrency_full 表示当时没有空闲名额，当前输出留给主模型，后续新输出会重新评估。旧版 turn_budget 表示达到累计上限。重复调用和相同材料分别去重。
- events.id 关联 workers.id。injected 表示草稿已放入后续请求，collected 表示显式取回，均不代表主模型采纳。无 delivery 需结合失败、取消和轮次结束时间判断。
- workerLeadOverlapMs 是普通主模型请求与次模型任务执行区间交集的并集，扣除重试间隔，不等于 GPU 并发时间或节省时间。collectWaitMs 是显式等待收集耗时之和。attempts 和 workers 可定位重试、请求延迟与 Token。自动分流的纯文本、报告另看 attempts.phase。
- 自动分析保留原始工具输出，会增加一部分 Token。只发送同 API 工具文本片段，疑似敏感文本跳过，规则无法识别所有敏感内容。敏感工作可选仅主模型。
