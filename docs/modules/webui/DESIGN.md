# Research Web UI：设计

状态：已实现并完成本地验收（2026-11-08）。模块：现有 Step 01–05 的只读展示扩展，不新增计算 stage。

## 产品结构

面向研究人员和维护者，回答三组问题：现在能算什么、有哪些数据、已经研究及算出了什么。第一版支持浏览、筛选、追溯、有限结果预览；创建 Study、编辑/冻结 FeatureSet、启动/恢复 Run 留到后续版本。

默认中文界面，保留领域英文名和精确 ID。左侧导航，顶部连接状态与全局搜索入口，主区采用可分页表格及详情页。搜索第一版限当前目录类别，不承诺跨实体全文搜索。桌面优先，窄屏导航折叠，表格允许横向滚动。

| 导航 | 页面内容 | 主要下一步 |
|---|---|---|
| 总览 | 当前数据库、连接状态；目录数量与研究数量分别展示，缺少计数时标明未知 | 进入目录或 Study |
| Features | 公式模板 / 已登记具体定义两个 tab；primitive、business、statistical 分类 | 公式、参数域、依赖、时间规则详情 |
| Statistical calculators | 描述统计、catch22、精选 tsfeatures；方法、单位、输入条件及后端版本 | 查看适用输入及关联具体 Feature |
| Time horizons | 业务 L、统计 W、采样/stride、未来响应 H 四类 | 查看使用该配置的定义 |
| Datasets | 已登记 DataSource 精确版本、合约、覆盖、时间语义及质量限制 | 数据源详情和关联研究 |
| Studies | 目标、状态、revision、数据源、FeatureSet、backlog | Study 工作台 |
| FeatureSets | 全局列表；draft/frozen、版本、parent、条目及解析 outputs | 组合详情及结果 |

## Study 工作台

头部：研究名、目标、revision、状态。下方 tabs：概况 / FeatureSets / Runs / Results / Reviews。

结果页的固定筛选条：Study revision、FeatureSet 精确版本、DataSource 精确版本、真实合约、交易日/时间区间、session；Run 是可选附加筛选。默认复用 Study default_scope/default_feature_set_ref，缺失时要求用户选择，不擅自选全历史。Coverage 涉及多个 split 时分组展示，不能汇总成单个可复用结果。

```text
Study / liquidity                     revision 3       Active
[概况] [FeatureSets] [Runs] [Results] [Reviews]
FeatureSet [profile@2] Source [l2@v] Contract [T…]
范围 [start, end)   Session […]          [应用筛选]
结果状态：已处理 / 文件健康 / 数值有效，分别显示
条目        Feature ref       状态       覆盖        实际生产 Run
obi         …@…               有结果     …           Run A（复用）
entropy     …@…               部分覆盖   …           Run C
选择条目 → 结果详情 → 质量 / 血缘 / 数值预览
```

表中所有数量来自查询；此线框中的省略号不代表实际数据。

## FeatureSet 结果与跨版本使用

FeatureSet 是配置，不具有全局“已跑完”状态。结果页标题始终包含 Study + set ref + source + scope；已登记但未选中、不在 backlog、无运行、有失败、部分覆盖等情况须保留后端诊断，不能全显示为“无结果”。

主视图按 item/output 展示；相同 Feature 在多个 item 中引用时，保留别名映射，底层 result_id 去重。区分实际生产 Run 与当前消费 Run；缓存结果可以早于当前 FeatureSet 版本。

支持选择两个 frozen FeatureSet 对照：共同定义、新增定义、移除定义，以及当前范围下的结果引用。共同项按 feature_ref + definition_hash 匹配，跨源/split/范围差异额外标记。第一版提供联合长表预览，不自动构建可回测宽表，不隐式补齐日期、填值或做 as-of join。

例：set1={A,B} 的 Run A 已完成，set2={A,B,C} 的 Run B 复用 A/B、计算 C。set2 页面应列出三项；A/B 显示 producer=Run A、consumer=Run B，原始数值只读取一次。若 set2={C}，则单独页面仅显示 C，显式选择 set1+set2 联合查看才显示 A/B/C。

## 详情与可视化

- Feature：版本/hash、公式及原文来源、参数、单位、输入角色、依赖 refs、L/W/采样、有效性要求；公式缺失时显示未提供，不根据名称猜公式。
- Calculator：metric ref、库/版本、固定参数、最低样本、输入 view 条件；“实现支持”“本库登记”“运行环境检查”分列，unknown 不变成 ready。
- Dataset：source ref/hash、覆盖、schema/mapping/calendar/session/split/gap refs 和 availability mode。只展示已有摘要，不扫描原始行情补算画像。
- Result：quality、health/checked_at、coverage、依赖 refs、producer/consumer、artifact manifest 元数据。数值表为主；可选折线图仅绘制当前预览页，显著标明“当前页样本”，不作为全范围趋势。保留 null、会话和缺口断点。
- 时间内部 UTC，显示支持 UTC / Asia/Shanghai，切换不改变查询时间点；明确 trade_date 与自然日的差别。

## 状态与交互

每页具有 loading、empty、error、partial、正常状态。owner 离线显示重试入口；禁止自动创建数据库或启动 owner。筛选使用 URL query，可复制和刷新恢复；切换筛选清空旧 cursor 与旧结果。迟到请求不得覆盖新筛选结果。

所有错误显示 request_id 与可读原因。未校验文件时显示“未校验”，不能显示“健康”；禁止以表格当前页条数代表总数。刷新为用户触发，Run 详情可选有限轮询，页面隐藏时停止。

关联：[需求](PRD.md)、[技术方案](TECHNICAL_PLAN.md)、[执行 spec](SPEC.md)。
