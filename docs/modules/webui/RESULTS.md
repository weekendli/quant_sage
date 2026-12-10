# Research Web UI — Implementation Results

状态：**COMPLETE**（W01–W04 与 VERIFY V01–V13 本地验收通过）。日期：2026-11-08。

## Scheduler 子模块（2026-11-13）

独立 Scheduler 子模块已在同一 WebUI 中完成源码与隔离验收：全局四类型任务列表、五视图、owner/队列证据、任务明细、自动刷新/暂停/stale、真实临时 owner socket、浏览器和 10k/30k 性能验证。实施结果和回滚见 [Scheduler RESULTS](scheduler/RESULTS.md)。

主 `quantsage-research-owner.service` 与 `quantsage-webui.service` 当前仍为 active/enabled 的旧运行版本；live owner 不包含新 Scheduler RPC，故本轮**未部署**，以下 2026-11-08 基础模块历史记录保持不变。

## 交付范围

| 层 | 位置 | 内容 |
|---|---|---|
| Owner discovery | `quantsage_discovery/research/discovery.py` | 有界能力目录、环境证据、Source/Study/history/FeatureSet/Run 列表、result lineage、owner 侧 coverage 预算 |
| Owner RPC | `service.py`、`rpc.py`、`catalog.py`、`queries.py` | SPEC §1 固定 allowlist、HMAC cursor、Feature `q`、错误码和预算 |
| Web application | `src/module/webui/` | FastAPI/Jinja2 app、RPC reader、目录页、研究工作台、结果预览、集合对照、本地 CSS/JS |
| Packaging | `pyproject.toml` | `module.webui` 包发现、`webui` extra、`quantsage-webui` 入口、模板/static package data |
| Tests | `tests/test_research_discovery.py`、`test_webui_http.py`、`test_webui_results.py`、`webui_fixtures.py` | RPC、HTTP、A/B/C、错误、分页、预算、预览和页面回归 |

Web 进程只调用同用户 owner Unix socket；没有 `Registry(...)`、DuckDB 连接、任意 SQL/RPC、浏览参数文件路径或下载入口。研究配置和数值文件只读；显式 result preview 允许既有 health audit 追加记录。

## 启动

```bash
python -m pip install -e '.[webui]'
install -d -m 700 /tmp/quantsage-owner

quantsage research owner serve \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock

quantsage-webui \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --host 127.0.0.1 \
  --port 8765
```

本地启动打开 `http://127.0.0.1:8765`。默认只接受 loopback Host；UI
不管理 owner 生命周期。用户后续授权的 Brighton LAN 发布见本文末节。

## 自动验证

| 检查 | 实际结果 |
|---|---|
| 完整 pytest | `376 passed, 1 warning in 80.53s` |
| Web 修复后定向回归 | `24 passed in 0.84s` |
| W01 discovery + 既有查询/owner socket | `17 passed`；更早的 owner 回归组 `47 passed` |
| 目标代码 Ruff | 通过 |
| 全项目 Ruff | `git diff --check` 通过；全项目 check 仅余既有 `docs/references/inspect_l2_sample.py` 两处 RUF046 |
| Editable 安装 | 从 `/tmp` 可运行 `quantsage-webui --help`，模板/static 存在 |
| Wheel | `/tmp/quantsage-webui-final5-dist/quantsage_discovery-0.1.0-py3-none-any.whl`，304 KiB，SHA-256 `101a1cb6ab30d93e6682d97cace8474f3f3363b0e2bd5e19490d387a4a6dea72` |
| Wheel 安装 | 临时 venv 中入口可运行；`study_results.html`、`routes_research.py`、`static/favicon.svg` 均存在 |

关键依赖：Python 3.12.3、FastAPI 0.136.3、Starlette 0.52.1、Jinja2 3.1.6、HTTPX 0.28.1、Uvicorn 0.54.0。

## V01–V13

| 验收项 | 状态 | 证据 |
|---|---|---|
| V01 能力目录 | PASS | 空库 17 descriptive / 22 catch22 / 8 tsfeatures 与 3 providers；内置、登记、pending、mismatch、backend unknown/unavailable 分离 |
| V02 时间规则 | PASS | L 来自 `business_windows.LOOKBACKS`；W、sampling、stride 使用统一 duration 域；H 明确 unavailable |
| V03 对象发现 | PASS | Source/Study revision/history/FeatureSet/Run 分页、筛选和详情 |
| V04 分页错误 | PASS | 105 Study 跨页无重漏；cursor 绑定筛选；未知字段、非法范围、q>128 拒绝 |
| V05 结果复用 | PASS | A/B/C、仅 C、共同/新增/移除、producer/consumer、result_id 去重 |
| V06 覆盖质量 | PASS | processed coverage、health、n_total/n_valid 分开；source gap、partial、missing artifact 显式；coverage 按 source+split 分组，混合 split 标记 |
| V07 预览 | PASS | 原始 refs 和去重后 refs 都有 100 上限；500 行上限；null/零行保留；当前页不冒充全量 |
| V08 血缘 | PASS | Feature→Result→source/split/producer/current-Study consumer 可追溯 |
| V09 单 owner | PASS | Web 无 DuckDB/Registry/SQL/path API；真实 owner socket 集成通过 |
| V10 成本预算 | PASS | coverage owner 侧 500 partition、20s；Web 请求跨全部 RPC 累计 30s deadline；列表不自动全量校验 |
| V11 页面质量 | PASS | 深链接、筛选、loading/empty/error/partial、时区、迟到导航和 `390×844` 窄屏；桌面/移动 console 与 page errors 为空 |
| V12 分发运行 | PASS | loopback non-allow；Host `testserver`/外部 Host 拒绝；wheel 模板、static、入口完整 |
| V13 真实冒烟 | PASS | 以下两项真实有限范围浏览；未启动新计算 |

## 真实数据验收

### 主 research registry

- Study：`real_abc_study` revision 3。
- DataSource：`cffex_treasury_l2_full79@2`。
- FeatureSets：`real_abc_candidates@1`、`real_abc_candidates@2`。
- 范围：`T2603`，`2026-01-05T01:30:00Z`–`07:15:00Z`，morning + afternoon sessions。
- Coverage：12 targets，24 requested intervals，14 processed，100,618 observed points，98,241 valid points，0 source gaps。
- 该 registry 的历史结果按当前 computation fingerprint 已失效，页面/预览明确返回 `ARTIFACT_INVALID`；没有用零行或旧缓存伪造成功。
- 集合对照：共同定义 11、右侧新增 1、左侧移除 0，联合去重 result refs 14。

### Remediation acceptance registry

- Registry：`/tmp/quantsage-remediation-20261108-v2/research.duckdb`。
- Study：`real_abc_study` revision 2。
- DataSource：`remediation_cffex_full79@1`。
- FeatureSets：`real_abc_candidates@1/@2`。
- 范围：`T2603`，`2026-01-05T01:30:00Z`–`07:15:00Z`，morning + afternoon sessions。
- Run：A `run_979612f3321f4f7da50f0eb4aedcb9c6`、B `run_2a73644414724e1188ebc02e46bd9060`、C `run_926c31dd06f840ec9dfdb8b1482d6b7a`。
- 有效 preview：`result_591c954ec0cf2c38bd464a24bf8d211c`，`verified`，`available_time` 保持 null。
- 复用 lineage：`result_53604bb678f50fb2e292d705821bfe2d` producer Run A；当前 Study consumer 为 B/C，`relation=CACHED`。
- 联合 preview 保留 14 个唯一 ref，meta 保留 source/split；不同 source/split 不互换、不自动 join/fill。

本次验收未创建 Study/FeatureSet、未提交 Run、未执行新计算，也未扫描完整原始行情。

## 浏览器证据

使用 `agent-browser`，桌面与 `390×844` 移动视口；关键文件位于 `docs/modules/webui/screenshots/`。

- [01-overview.png](screenshots/01-overview.png)
- [02-features-search.png](screenshots/02-features-search.png)
- [04-calculators-page2.png](screenshots/04-calculators-page2.png)
- [05-horizons.png](screenshots/05-horizons.png)
- [06-study-results.png](screenshots/06-study-results.png)
- [07-feature-set-comparison.png](screenshots/07-feature-set-comparison.png)
- [08-mobile-results.png](screenshots/08-mobile-results.png)
- [09-result-preview.png](screenshots/09-result-preview.png)
- [10-joint-preview.png](screenshots/10-joint-preview.png)
- [11-reused-result-lineage.png](screenshots/11-reused-result-lineage.png)
- [12-owner-offline.png](screenshots/12-owner-offline.png)
- [13-lan-overview.png](screenshots/13-lan-overview.png)
- [14-n1-entry.png](screenshots/14-n1-entry.png)

## 明确限制

- 主 registry 的旧结果 artifact 当前不可验证，真实成功 preview 使用既有 remediation registry；这不是 fixture 冒烟。
- 仍不提供写操作、Run 启动/恢复、自动宽表、as-of join、value fill 或任意下载。
- Web 请求累计 30s deadline；owner 单次 coverage 典型真实范围本次约 0.29s，不构成全历史性能承诺。
- FastAPI TestClient 在 0.52.x 有 Starlette `BlockingPortal` deprecation warning，不影响测试结果。

## LAN 发布（用户后续授权）

- 入口：`http://192.168.1.102:8765/`；N1 服务目录：
  `http://192.168.1.254/#quantsage-webui`。
- nginx 仅监听 Brighton `192.168.1.102:8765`，ACL 为
  `192.168.1.0/24` + loopback，并限制 Host。
- Web backend 仍只监听 `127.0.0.1:8766`；研究 owner 使用
  `/run/quantsage-research/owner.sock`。
- 两个 systemd 单元与 nginx 均 enabled/active；N1→Brighton 首页和环境 API
  返回 200，浏览器无 console/page error。
- 无应用登录，适用范围为受信任局域网。
- 部署与回滚：`/home/jianl/ops/quantsage-webui/`；
  `sudo bash /home/jianl/ops/quantsage-webui/rollback.sh`。
