"""Human-readable LaTeX formulas and meanings for built-in research features.

This module is a presentation guide, not a second feature registry.  It is
keyed by stable built-in template/metric IDs and never changes feature
identity, definition hashes, or execution semantics.  Registered definitions
without a matching built-in guide deliberately remain "not provided".
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

_L2_SOURCE = "docs/references/gov_bond_l2_feature_spec.md"
_STEP04_SOURCE = "docs/steps/04_business_features/SPEC.md"
_STEP05_SOURCE = "docs/steps/05_statistical_features/SPEC.md"


def _guide(
    meaning: str,
    formula_latex: str,
    *,
    variables: str | None = None,
    reading: str | None = None,
    source_ref: str,
    caveat: str | None = None,
) -> dict[str, Any]:
    return {
        "available": True,
        "meaning": meaning,
        "formula_latex": formula_latex.strip(),
        "variables": variables,
        "reading": reading,
        "source_ref": source_ref,
        "caveat": caveat,
    }


FEATURE_GUIDES: dict[str, dict[str, Any]] = {
    # Step 03-A primitives
    "l2_mid": _guide(
        "最优买价与最优卖价的算术中点，表示当前 touch 的即时参考价格。",
        r"\operatorname{mid}_t=\frac{b_t^{(1)}+a_t^{(1)}}{2}",
        variables=r"$b_t^{(1)},a_t^{(1)}$：时点 $t$ 的最优买价、最优卖价。",
        source_ref=f"{_L2_SOURCE} §4.1",
    ),
    "l2_spread_ticks": _guide(
        "最优卖价与最优买价之差，以合约历史 tick size 归一化，表示即时跨价成本。",
        r"\operatorname{spreadTicks}_t=\frac{a_t^{(1)}-b_t^{(1)}}{\tau_t}",
        variables=r"$\tau_t$：合约与交易日对应的历史最小价格变动单位。",
        reading="数值越大，touch 价差越宽；该值是 tick 数，不是收益率。",
        source_ref=f"{_L2_SOURCE} §4.2",
    ),
    "l2_depth_bid_1": _guide(
        "买一价位的可见委托数量，表示最靠近市场的买方展示深度。",
        r"D_t^{B,1}=v_t^{B,1}",
        variables=r"$v_t^{B,1}$：买一可见数量。",
        source_ref=f"{_L2_SOURCE} §1, §4.4",
    ),
    "l2_depth_ask_1": _guide(
        "卖一价位的可见委托数量，表示最靠近市场的卖方展示深度。",
        r"D_t^{A,1}=v_t^{A,1}",
        variables=r"$v_t^{A,1}$：卖一可见数量。",
        source_ref=f"{_L2_SOURCE} §1, §4.4",
    ),
    "l2_depth_imbalance_1": _guide(
        "买一与卖一可见数量之差相对两侧总深度，表示 touch 展示流动性的方向不平衡。",
        r"\operatorname{L1Imb}_t=\frac{v_t^{B,1}-v_t^{A,1}}{v_t^{B,1}+v_t^{A,1}}",
        reading=r"$>0$ 偏向买方展示深度，$<0$ 偏向卖方；分母为零时为 NA。",
        source_ref="quantsage_discovery.research.l2_primitives._compute_value",
    ),
    "l2_microprice_proxy": _guide(
        "用对手方一档数量加权最优买卖价得到的 touch 价格代理；它不是成交价。",
        r"\operatorname{micropriceProxy}_t=\frac{a_t^{(1)}v_t^{B,1}+b_t^{(1)}v_t^{A,1}}"
        r"{v_t^{B,1}+v_t^{A,1}}",
        caveat="该量只反映当前盘口展示，不应解释为已实现交易价格或公平价值。",
        source_ref="quantsage_discovery.research.l2_primitives._compute_value",
    ),
    "l2_quote_interarrival": _guide(
        "同一 session 内相邻有效报价观察之间的秒数间隔，表示报价更新节奏。",
        r"\Delta_t^{(q)}=t_i-t_{i-1}\quad\text{(seconds)}",
        caveat="观察间隔不等于订单到达强度；首条观察没有前一观察时输出 NA。",
        source_ref="quantsage_discovery.research.l2_primitives._compute_value",
    ),
    "l2_obi_snapshot": _guide(
        "指定 tick-distance 空间内买卖可见深度的方向不平衡，表示当前盘口的空间 OBI。",
        r"D_t^{S}(d)=\sum_{i=1}^{5}v_{i,t}^{S}\mathbf{1}"
        r"\left(\left|\frac{p_{i,t}^{S}-p_t^{(1)}}{\tau_t}\right|\leq d\right),"
        r"\qquad \operatorname{OBI}_t(d)="
        r"\frac{D_t^{B}(d)-D_t^{A}(d)}{D_t^{B}(d)+D_t^{A}(d)}",
        source_ref=f"{_L2_SOURCE} §4.3–§4.4, §5 F02",
    ),
    "l2_wobi_snapshot": _guide(
        "按距离 touch 的衰减权重汇总指定空间内深度后的方向不平衡，近端流动性权重更高。",
        r"WD_t^{S}(d)=\sum_i\frac{v_{i,t}^{S}}{1+\delta_{i,t}^{S}}"
        r"\mathbf{1}(\delta_{i,t}^{S}\leq d),\quad"
        r"\delta_{i,t}^{B}=\frac{b_t^{(1)}-b_{i,t}}{\tau_t},\quad"
        r"\delta_{i,t}^{A}=\frac{a_{i,t}-a_t^{(1)}}{\tau_t},\quad"
        r"\operatorname{WOBI}_t(d)=\frac{WD_t^{B}(d)-WD_t^{A}(d)}"
        r"{WD_t^{B}(d)+WD_t^{A}(d)}",
        reading="最终方向由加权买卖深度之差除以两者之和得到。",
        source_ref=f"{_L2_SOURCE} §4.3–§4.4, §5 F03",
    ),
    "l2_min_coverage_snapshot": _guide(
        "指定空间内较弱一侧对目标订单规模的覆盖率，表示双边容量中的短板。",
        r"q_t(\alpha)=\alpha\frac{D_t^{B,5}+D_t^{A,5}}{2},\quad"
        r"\operatorname{Coverage}_t^{S}(d,q)=\min\left(1,\frac{D_t^{S}(d)}{q_t}\right),"
        r"\quad \operatorname{MinCoverage}_t=\min_S\operatorname{Coverage}_t^{S}",
        variables=r"$\alpha\in\{0.25,0.50,1.00\}$ 对应 q25/q50/q100。",
        source_ref=f"{_L2_SOURCE} §3.2, §5 F04",
    ),
    "l2_capacity_imb_snapshot": _guide(
        "先把每侧空间深度截断到目标规模，再计算容量方向不平衡，表示目标 size 下哪一侧更脆弱。",
        r"C_t^{S}(d,q)=\min(D_t^{S}(d),q_t),\quad"
        r"\operatorname{CapacityImb}_t=\frac{C_t^{B}(d,q)-C_t^{A}(d,q)}"
        r"{C_t^{B}(d,q)+C_t^{A}(d,q)}",
        source_ref=f"{_L2_SOURCE} §5 F05",
    ),
    "l2_size_spread_snapshot": _guide(
        "买单走 ask、卖单走 bid 各消耗目标规模后的 VWAP 之差，以 tick 表示 size-conditioned 跨价成本。",
        r"\operatorname{VWAP}_t^{S}(q)=\frac{1}{q_t}\sum_i p_{i,t}^{S}x_{i,t}^{S}(q),"
        r"\quad \operatorname{SizeSpread}_t(q)="
        r"\frac{\operatorname{VWAP}_t^{buy}(q)-\operatorname{VWAP}_t^{sell}(q)}{\tau_t}",
        caveat="五档可见深度不足以完整覆盖目标规模时输出 NA。",
        source_ref=f"{_L2_SOURCE} §5 F06",
    ),
    "l2_fill_dist_asym_snapshot": _guide(
        "相同目标规模向上买与向下卖所需 tick 距离的不对称，用于比较 ask 与 bid 的脆弱侧。",
        r"\operatorname{FillDistAsym}_t(q)=\frac{d_t^{buy}(q)-d_t^{sell}(q)}"
        r"{1+d_t^{buy}(q)+d_t^{sell}(q)}",
        reading=r"$>0$ 表示 ask 侧需要更深的价格路径，$<0$ 表示 bid 侧更深。",
        source_ref=f"{_L2_SOURCE} §5 F07",
    ),
    "l2_walk_cost_asym_snapshot": _guide(
        "相同目标规模下，买入与卖出 VWAP 相对 midpoint 的执行成本不对称。",
        r"c_t^{buy}(q)=\frac{\operatorname{VWAP}_t^{buy}(q)-m_t}{\tau_t},\quad "
        r"c_t^{sell}(q)=\frac{m_t-\operatorname{VWAP}_t^{sell}(q)}{\tau_t},\quad"
        r"\operatorname{WalkCostAsym}_t(q)=\frac{c_t^{buy}(q)-c_t^{sell}(q)}"
        r"{c_t^{buy}(q)+c_t^{sell}(q)}",
        reading=r"$>0$ 表示 ask 侧执行成本更高，$<0$ 表示 bid 侧更高。",
        source_ref=f"{_L2_SOURCE} §5 F08",
    ),
    "l2_visible_depth_bid_5": _guide(
        "买一至买五全部可见数量之和，表示买方可见五档深度。",
        r"D_t^{B,5}=\sum_{i=1}^{5}v_{i,t}^{B}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_visible_depth_ask_5": _guide(
        "卖一至卖五全部可见数量之和，表示卖方可见五档深度。",
        r"D_t^{A,5}=\sum_{i=1}^{5}v_{i,t}^{A}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_depth_ref_5": _guide(
        "买卖两侧五档可见深度的平均值，用作当前盘口的参考容量。",
        r"D_t^{ref}=\frac{D_t^{B,5}+D_t^{A,5}}{2}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_target_size_q25": _guide(
        "当前五档参考容量的 25%，是 q25 目标订单规模。",
        r"q_t(0.25)=0.25\,D_t^{ref}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_target_size_q50": _guide(
        "当前五档参考容量的 50%，是 q50 目标订单规模。",
        r"q_t(0.50)=0.50\,D_t^{ref}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_target_size_q100": _guide(
        "当前五档参考容量的 100%，是 q100 目标订单规模。",
        r"q_t(1.00)=1.00\,D_t^{ref}",
        source_ref=f"{_L2_SOURCE} §3.2",
    ),
    "l2_active_buy_cumulative": _guide(
        "供应商提供的日内累计主动买量原值；保留累计口径，不在这里再次差分。",
        r"B_t^{(cum)}=\mathrm{BUYVOL}_t",
        source_ref=f"{_L2_SOURCE} §1",
    ),
    "l2_active_sell_cumulative": _guide(
        "供应商提供的日内累计主动卖量原值；保留累计口径，不在这里再次差分。",
        r"S_t^{(cum)}=\mathrm{SELLVOL}_t",
        source_ref=f"{_L2_SOURCE} §1",
    ),
    "l2_buy_cumulative_reset": _guide(
        "累计主动买量相对同一 session 前一观察下降时记 1，否则记 0。",
        r"R_t^{B}=\mathbf{1}\left(\mathrm{BUYVOL}_t<\mathrm{BUYVOL}_{t^-}\right)",
        source_ref="quantsage_discovery.research.l2_primitives._flow_value",
    ),
    "l2_sell_cumulative_reset": _guide(
        "累计主动卖量相对同一 session 前一观察下降时记 1，否则记 0。",
        r"R_t^{S}=\mathbf{1}\left(\mathrm{SELLVOL}_t<\mathrm{SELLVOL}_{t^-}\right)",
        source_ref="quantsage_discovery.research.l2_primitives._flow_value",
    ),
    "l2_trade_volume_interval": _guide(
        "源数据中的区间成交量原值；该字段已经表示相邻快照间成交，禁止再次差分。",
        r"V_t^{(int)}=\mathrm{TRADEVOLUME}_t",
        caveat="窗口聚合时直接求和；负值视为无效区间成交。",
        source_ref=f"{_L2_SOURCE} §1, §9.5",
    ),
    "l2_tick_size": _guide(
        "按合约与交易日选择的精确历史最小价格变动单位。",
        r"\tau_t=\operatorname{tickSize}(\mathrm{SYMBOL}_t,\mathrm{TRADINGDATE}_t)",
        source_ref=f"{_L2_SOURCE} §2",
    ),
    # Step 04 business families
    "business_spread_ticks": _guide(
        r"回看窗口 $L$ 内逐快照 tick 价差的算术平均，表示该时间尺度的即时跨价成本。",
        r"\overline{x}_t^{(L)}=\frac{1}{n_t}\sum_{u\in(t-L,t]}x_u,"
        r"\quad x_u=\operatorname{spreadTicks}_u",
        source_ref=f"{_STEP04_SOURCE} F01",
    ),
    "business_obi": _guide(
        r"回看窗口 $L$ 内单快照空间 OBI 的有效均值，表示指定价格空间的方向性不平衡。",
        r"OBI_t^{(L)}(d)=\frac{1}{n_t(d)}\sum_{u\in(t-L,t]}"
        r"\operatorname{OBI}_u(d)\mathbf{1}(\mathrm{valid}_u)",
        reading=r"$>0$ 偏向 bid 展示深度，$<0$ 偏向 ask；平均值只使用有效快照。",
        source_ref=f"{_STEP04_SOURCE} F02",
    ),
    "business_wobi": _guide(
        r"回看窗口 $L$ 内距离加权单快照 WOBI 的有效均值，降低远端挂单的过度影响。",
        r"WOBI_t^{(L)}(d)=\frac{1}{n_t(d)}\sum_{u\in(t-L,t]}"
        r"\operatorname{WOBI}_u(d)\mathbf{1}(\mathrm{valid}_u)",
        source_ref=f"{_STEP04_SOURCE} F03",
    ),
    "business_min_coverage": _guide(
        r"回看窗口 $L$ 内较弱一侧对逐快照目标规模覆盖率的均值，表示双边容量的历史短板。",
        r"MinCoverage_t^{(L)}(d,\alpha)=\frac{1}{n_t(d,\alpha)}"
        r"\sum_{u\in(t-L,t]}\operatorname{MinCoverage}_u(d,\alpha)"
        r"\mathbf{1}(\mathrm{valid}_u)",
        source_ref=f"{_STEP04_SOURCE} F04",
    ),
    "business_capacity_imb": _guide(
        r"回看窗口 $L$ 内 size-conditioned 容量不平衡的均值，表示目标规模下哪一侧容量更弱。",
        r"CapacityImb_t^{(L)}(d,\alpha)=\frac{1}{n_t(d,\alpha)}"
        r"\sum_{u\in(t-L,t]}\operatorname{CapacityImb}_u(d,\alpha)"
        r"\mathbf{1}(\mathrm{valid}_u)",
        source_ref=f"{_STEP04_SOURCE} F05",
    ),
    "business_size_spread": _guide(
        r"回看窗口 $L$ 内 size-conditioned VWAP 跨价成本的均值，仅使用双边都能完整覆盖目标规模的快照。",
        r"SizeSpread_t^{(L)}(q)=\frac{1}{n_t^{both}(q)}"
        r"\sum_{u\in(t-L,t]}\operatorname{SizeSpread}_u(q)"
        r"\mathbf{1}(\mathrm{fill}_u^{buy})\mathbf{1}(\mathrm{fill}_u^{sell})",
        source_ref=f"{_STEP04_SOURCE} F06",
    ),
    "business_fill_dist_asym": _guide(
        r"单快照 $q$ 规模买入与卖出所需 tick 距离的不对称；用于比较 ask 与 bid 哪一侧更脆弱。",
        r"\operatorname{FillDistAsym}_t(q)=\frac{d_t^{buy}(q)-d_t^{sell}(q)}"
        r"{1+d_t^{buy}(q)+d_t^{sell}(q)}",
        caveat="F07 的 horizon 聚合语义仍为 pending_semantics；本页只定义单快照公式，不把窗口均值冒充为原定义。",
        source_ref=f"{_STEP04_SOURCE} F07, 补充执行语义",
    ),
    "business_walk_cost_asym": _guide(
        r"单快照 $q$ 规模买入与卖出 VWAP 相对 midpoint 的执行成本不对称。",
        r"\operatorname{WalkCostAsym}_t(q)=\frac{c_t^{buy}(q)-c_t^{sell}(q)}"
        r"{c_t^{buy}(q)+c_t^{sell}(q)}",
        caveat="F08 的 horizon 聚合语义仍为 pending_semantics；本页只定义单快照公式，不把窗口均值冒充为原定义。",
        source_ref=f"{_STEP04_SOURCE} F08, 补充执行语义",
    ),
    "business_active_flow_imb": _guide(
        r"同一 session 内累计主动买卖量在回看窗口端点的数量差，再计算方向不平衡。",
        r"B_h(t)=\mathrm{BUYVOL}_t-\mathrm{BUYVOL}_{t-h},\quad "
        r"S_h(t)=\mathrm{SELLVOL}_t-\mathrm{SELLVOL}_{t-h},\quad "
        r"AFI_h(t)=\frac{B_h(t)-S_h(t)}{B_h(t)+S_h(t)}",
        caveat="累计量 reset、端点缺失、端点过龄或分母为零时输出 NA。",
        source_ref=f"{_STEP04_SOURCE} F09, F09–F12 窗口级组合",
    ),
    "business_volume_to_depth": _guide(
        r"回看窗口内原生区间成交量之和，除以同一窗口的平均参考深度。",
        r"V_h(t)=\sum_{u\in(t-h,t]}\mathrm{TRADEVOLUME}_u,\quad"
        r"\overline{D}_h^{ref}(t)=\frac{1}{n_t}\sum_{u\in(t-h,t]}D_u^{ref},"
        r"\quad VDP_h(t)=\frac{V_h(t)}{\overline{D}_h^{ref}(t)}",
        caveat="成交量是原生区间量，直接求和，不能再次差分。",
        source_ref=f"{_STEP04_SOURCE} F10",
    ),
    "business_mid_move_ticks": _guide(
        r"窗口终点 midpoint 相对同 session 过去有效端点 midpoint 的位移，以当前 tick size 表示。",
        r"M_h(t)=\frac{m_t-m_{u^*(t-h)}}{\tau_t},\quad "
        r"u^*(t-h)=\max\{u\leq t-h:\mathrm{mid}_u\ \text{valid}\}",
        caveat="端点 age 超限、历史不足或 tick 缺失时输出 NA。",
        source_ref=f"{_STEP04_SOURCE} F11",
    ),
    "business_flow_impact_eff": _guide(
        r"单位“相对盘口容量”的净主动流对应多少 tick 价格位移，表示 flow 的价格响应效率。",
        r"NF_h=B_h-S_h,\quad"
        r"\operatorname{Efficiency}_h(t)=\frac{\operatorname{sign}(NF_h)\,M_h(t)}"
        r"{|NF_h|/\overline{D}_h^{ref}(t)+\varepsilon}",
        variables=r"$\varepsilon$ 是冻结在 Feature 参数中的数值稳定常数；默认 $10^{-12}$。",
        reading="数值越大表示同样归一化 flow 对应更大的同方向 tick 位移；不是未来收益预测。",
        caveat=r"$NF_h=0$、深度为零或其他依赖无效时输出 NA；epsilon 不用于掩盖不可识别情形。",
        source_ref=f"{_STEP04_SOURCE} F12, F09–F12 窗口级组合",
    ),
    "statistical_trailing": _guide(
        "在固定 clock-grid 的 trailing profile window 内，对所选输入序列计算一个明确选择的统计量。",
        r"m_t=F\left(\{x_u:u\in(t-W,t],\ \mathrm{valid}_u\}\right)",
        variables=r"$W$：统计画像窗口；$F$：feature 中冻结的具体 metric。",
        caveat="窗口必须完整；缺失、stale、已知缺口或样本门槛不足时输出 NA 与原因。",
        source_ref=f"{_STEP05_SOURCE} §4, §8",
    ),
}

def _metric(
    meaning: str,
    formula_latex: str,
    *,
    variables: str | None = None,
    reading: str | None = None,
    caveat: str | None = None,
) -> dict[str, Any]:
    return _guide(
        meaning,
        formula_latex,
        variables=variables,
        reading=reading,
        caveat=caveat,
        source_ref=f"{_STEP05_SOURCE} §5",
    )


_X = r"x_1,\ldots,x_n"
METRIC_GUIDES: dict[str, dict[str, Any]] = {
    "stat.mean": _metric(
        "有效样本的中心位置，使用算术平均。",
        rf"\operatorname{{mean}}({_X})=\frac{{1}}{{n}}\sum_{{i=1}}^n x_i",
        variables=r"$n$：窗口内实际有效、有限样本数。",
    ),
    "stat.std": _metric(
        "有效样本围绕均值的离散程度，使用样本标准差且自由度修正为 $n-1$。",
        rf"s({_X})=\sqrt{{\frac{{1}}{{n-1}}\sum_{{i=1}}^n(x_i-\bar x)^2}}",
        caveat=r"$n<2$ 时无法定义样本标准差。",
    ),
    "stat.median": _metric(
        "有序样本的中间值，较均值更不容易受极端值影响。",
        rf"\operatorname{{median}}({_X})=Q_{{0.50}}(x)",
    ),
    "stat.mad": _metric(
        "各样本到样本中位数绝对距离的中位数，表示稳健尺度。",
        rf"\operatorname{{MAD}}({_X})=\operatorname{{median}}_i\left|x_i-Q_{{0.50}}(x)\right|",
    ),
    "stat.iqr": _metric(
        "上四分位与下四分位之差，表示中间 50% 样本的离散范围。",
        rf"\operatorname{{IQR}}({_X})=Q_{{0.75}}(x)-Q_{{0.25}}(x)",
    ),
    "stat.q01": _metric(
        "1% 分位数，用于观察左尾。",
        r"Q_{0.01}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.q05": _metric(
        "5% 分位数，用于观察左尾。",
        r"Q_{0.05}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.q25": _metric(
        "25% 分位数，也称为下四分位数。",
        r"Q_{0.25}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.q75": _metric(
        "75% 分位数，也称为上四分位数。",
        r"Q_{0.75}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.q95": _metric(
        "95% 分位数，用于观察右尾。",
        r"Q_{0.95}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.q99": _metric(
        "99% 分位数，用于观察右尾。",
        r"Q_{0.99}(x)",
        caveat="分位插值规则由冻结实现固定；展示公式不重新定义后端插值细节。",
    ),
    "stat.min": _metric("有效样本中的最小值。", rf"\min({_X})"),
    "stat.max": _metric("有效样本中的最大值。", rf"\max({_X})"),
    "stat.zero_ratio": _metric(
        "窗口内精确等于零的样本比例。",
        rf"\operatorname{{zeroRatio}}({_X})=\frac{{1}}{{n}}\sum_{{i=1}}^n\mathbf{{1}}(x_i=0)",
    ),
    "stat.positive_ratio": _metric(
        "窗口内严格大于零的样本比例，只有输入具有方向含义时才应解释。",
        rf"\operatorname{{positiveRatio}}({_X})=\frac{{1}}{{n}}\sum_{{i=1}}^n"
        rf"\mathbf{{1}}(x_i>0)",
    ),
    "stat.negative_ratio": _metric(
        "窗口内严格小于零的样本比例，只有输入具有方向含义时才应解释。",
        rf"\operatorname{{negativeRatio}}({_X})=\frac{{1}}{{n}}\sum_{{i=1}}^n"
        rf"\mathbf{{1}}(x_i<0)",
    ),
    "stat.unchanged_ratio": _metric(
        "相邻样本保持相同的比例，表示离散序列的停滞程度。",
        rf"\operatorname{{unchangedRatio}}({_X})=\frac{{1}}{{n-1}}\sum_{{i=2}}^n"
        rf"\mathbf{{1}}(x_i=x_{{i-1}})",
        caveat=r"$n<2$ 时无相邻对；该量不是数据源中断概率。",
    ),
}

_CATCH22_MEANINGS = {
    "DN_HistogramMode_5": "粗分箱直方图的众数位置。",
    "DN_HistogramMode_10": "细分箱直方图的众数位置。",
    "CO_f1ecac": "自相关函数衰减到阈值以下所需的尺度。",
    "CO_FirstMin_ac": "自相关函数的第一个局部低点，表示首个依赖转折尺度。",
    "CO_HistogramAMI_even_2_5": "固定 lag 下直方图自动互信息，刻画非线性短期依赖。",
    "CO_trev_1_num": "时间反转不对称，比较序列正反方向的局部结构与噪声差。",
    "MD_hrv_classic_pnn40": "标准化增量超过阈值的比例，类比 HRV 中的大幅变化占比。",
    "SB_BinaryStats_mean_longstretch1": "序列高于/低于均值的二值化结果中的最长持续段。",
    "SB_TransitionMatrix_3ac_sumdiagcov": "粗粒度符号转移矩阵的对角协方差摘要。",
    "PD_PeriodicityWang_th0_01": "Wang 周期检测方法的周期结构摘要。",
    "CO_Embed2_Dist_tau_d_expfit_meandiff": "延迟嵌入点距离分布与指数拟合之间的平均差。",
    "IN_AutoMutualInfoStats_40_gaussian_fmmi": "互信息随 lag 衰减后首次达到最小值的尺度。",
    "FC_LocalSimple_mean1_tauresrat": "局部一阶平均预测的残差自相关时间尺度比。",
    "DN_OutlierInclude_p_001_mdrmd": "正向极端值首次出现时序的分布摘要。",
    "DN_OutlierInclude_n_001_mdrmd": "负向极端值首次出现时序的分布摘要。",
    "SP_Summaries_welch_rect_area_5_1": "Welch 矩形窗谱在低频带的功率占比。",
    "SB_BinaryStats_diff_longstretch0": "变化差分二值化后与零相关的最长持续段。",
    "SB_MotifThree_quantile_hh": "三分位符号序列的 motif 熵摘要。",
    "SC_FluctAnal_2_rsrangefit_50_1_logi_prop_r1": "R/S 波动尺度关系的 logistic 交叉摘要。",
    "SC_FluctAnal_2_dfa_50_1_2_logi_prop_r1": "DFA 波动尺度关系的 logistic 交叉摘要。",
    "SP_Summaries_welch_rect_centroid": "Welch 谱的重心位置，表示能量集中于哪些频率。",
    "FC_LocalSimple_mean3_stderr": "三点局部均值预测的标准误差。",
}

for _catch22_name, _meaning in _CATCH22_MEANINGS.items():
    METRIC_GUIDES[f"c22.{_catch22_name}"] = _guide(
        _meaning,
        r"m_t=\operatorname{catch22}_{" + r"\mathrm{" + _catch22_name.replace("_", r"\_") + "}" + r"}"
        r"\left(x_{t-W:t}\right)",
        variables=r"$W$：统计画像窗口；输入为窗口内有序、有限样本。",
        caveat=(
            "此处显示 canonical long-name 调用定义；精确数值算法以冻结的 "
            "pycatch22==0.4.5 源码为准，不根据名称自行重写。"
        ),
        source_ref=f"{_STEP05_SOURCE} §6.1",
    )

METRIC_GUIDES.update({
    "tsf.x_acf1": _guide(
        "一阶自相关，表示相邻样本之间的线性相关方向和强度。",
        r"\rho(1)=\operatorname{corr}(x_t,x_{t-1})",
        caveat="这是 tsfeatures 固定实现输出；不自动替代其他 ACF 估计器。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.x_acf10": _guide(
        "lag 1 到 10 的平方自相关之和，表示短期线性依赖总量。",
        r"\sum_{k=1}^{10}\rho(k)^2",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.x_pacf5": _guide(
        "lag 1 到 5 的平方偏自相关之和，表示控制中间 lag 后的短期线性依赖。",
        r"\sum_{k=1}^{5}\pi(k)^2",
        caveat="偏自相关求解和边界处理遵循锁定的 tsfeatures 实现。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.arch_r2_l12": _guide(
        "去均值序列平方对 12 个滞后回归得到的 $R^2$，作为波动聚集代理。",
        r"R^2_{\mathrm{ARCH}}=\operatorname{arch\_stat}(x;\mathrm{lags}=12,"
        r"\mathrm{demean}=\mathrm{TRUE})",
        caveat="返回值是 $R^2$，不是 $nR^2$、不是 p-value，也不能单凭该值宣布 ARCH 显著。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.spectral_entropy": _guide(
        "AR/Burg 谱估计的归一化谱熵，表示频率能量分布的复杂度。",
        r"H_{\mathrm{spec}}=-\sum_j p_j\log p_j,\qquad "
        r"p_j=\frac{S(f_j)}{\sum_k S(f_k)}",
        caveat="平滑、归一化和 Burg 实现细节以冻结 tsfeatures 版本为准。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.stability_w60": _guide(
        "标准化序列各 60 点非重叠块均值的方差，表示局部均值稳定性。",
        r"\operatorname{stability}(x;w=60)=\operatorname{Var}_b(\bar x_b^{(60)})",
        caveat="宽度是 60 个样本点；只有 1s clock 网格上才对应 60 秒。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.lumpiness_w60": _guide(
        "标准化序列各 60 点非重叠块方差的方差，表示局部波动是否成团。",
        r"\operatorname{lumpiness}(x;w=60)=\operatorname{Var}_b(s_b^{2,(60)})",
        caveat="宽度是 60 个样本点；只有 1s clock 网格上才对应 60 秒。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
    "tsf.crossing_points": _guide(
        "序列相邻符号侧别穿越样本中位数的次数；等于中位数的值归入低侧。",
        r"\operatorname{crossings}(x)=\sum_{i=2}^{n}"
        r"\mathbf{1}\left(z_i\neq z_{i-1}\right),\quad "
        r"z_i=\mathbf{1}(x_i>\operatorname{median}(x))",
        caveat="该值是次数，不是比例；跨不同样本长度比较时应额外记录 crossing rate。",
        source_ref=f"{_STEP05_SOURCE} §7.1",
    ),
})


def _resource(document: Mapping[str, Any]) -> dict[str, Any]:
    item = dict(document)
    payload = item.get("document")
    if isinstance(payload, Mapping):
        resource = payload.get("resource")
        if isinstance(resource, Mapping):
            return {**resource, "ref": item.get("ref"), "origin": item.get("origin")}
    return item


def _unavailable(*, metric_id: str | None = None) -> dict[str, Any]:
    explanation = (
        "未找到该内置指标的可审计公式说明；不根据名称猜测公式或含义。"
        if metric_id
        else "未找到该定义的可审计公式说明；不根据名称猜测公式或含义。"
    )
    return {
        "available": False,
        "meaning": None,
        "formula_latex": None,
        "variables": None,
        "reading": None,
        "source_ref": None,
        "caveat": None,
        "explanation": explanation,
    }


def metric_guide(document: Mapping[str, Any]) -> dict[str, Any]:
    """Return formula/meaning metadata for one metric capability or document."""
    resource = _resource(document)
    raw_id = (
        resource.get("metric_id")
        or resource.get("ref")
        or document.get("ref")
    )
    metric_id = str(raw_id or "").split("@", 1)[0]
    guide = METRIC_GUIDES.get(metric_id)
    if guide is None:
        return _unavailable(metric_id=metric_id or None)
    return {**guide, "formula_ref": resource.get("formula_ref")}


def feature_guide(document: Mapping[str, Any]) -> dict[str, Any]:
    """Return display-only formula/meaning metadata for a Feature or template."""
    resource = _resource(document)

    metric_id = str(
        resource.get("metric_ref")
        or (resource.get("parameters") or {}).get("metric_ref")
        or ""
    ).split("@", 1)[0]
    if metric_id:
        metric = metric_guide({"metric_id": metric_id})
        if metric["available"]:
            return {
                **metric,
                "meaning": f"在统计窗口 $W$ 内：{metric['meaning']}",
                "formula_ref": resource.get("formula_ref"),
            }

    template_ref = str(resource.get("template_ref") or "")
    template_id = (
        resource.get("template_id")
        or template_ref.split("@", 1)[0]
        or ""
    )
    primitive_id = (resource.get("source_requirements") or {}).get("primitive_id")
    if not template_id and primitive_id:
        template_id = f"l2_{primitive_id}"
    if not template_id and resource.get("kind") == "statistical":
        template_id = "statistical_trailing"

    guide = FEATURE_GUIDES.get(template_id)
    if guide is None:
        return _unavailable()

    parameters = resource.get("parameters") or {}
    parameter_parts = [
        f"{name}={value}"
        for name, value in sorted(parameters.items())
        if name != "metric_ref"
    ]
    return {
        **guide,
        "formula_ref": resource.get("formula_ref"),
        "parameters": parameter_parts,
    }


__all__ = [
    "FEATURE_GUIDES",
    "METRIC_GUIDES",
    "feature_guide",
    "metric_guide",
]
