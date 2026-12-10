"""Read-only Q1 events and trend research viewer for local published artifacts."""

import argparse
import json
from collections import Counter
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote, urlsplit

import duckdb
import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from plotly.offline import get_plotlyjs
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import Response

ROOT = Path(__file__).resolve().parents[1]
RESEARCH = ROOT / "artifacts/research"
UI = Path(__file__).with_name("observation_ui")
MARKET = Path("/data/marketdata-backup/futures/treasury_futures/parquet/l2_snapshot/v1")
TICKS = {
    row["product"]: float(row["tick_size"])
    for row in json.loads((ROOT / "configs/reference/cffex_market_metadata_2025.json").read_text())[
        "tick_rules"
    ]
}
EVENT_FIELDS = """
    episode_id, session_id, item_id, event_type, direction, strength,
    epoch_ms(trigger_time) AS trigger_ms, epoch_ms(detected_time) AS detected_ms,
    epoch_ms(start_time) AS start_ms, epoch_ms(end_time) AS end_ms,
    epoch_ms(censor_time) AS censor_ms, robust_z_peak, sampling_interval, quality_flags
"""
SESSION = """
    CASE WHEN TRADINGTIME::TIME >= TIME '09:30' AND TRADINGTIME::TIME < TIME '11:30'
         THEN 'continuous_morning'
         WHEN TRADINGTIME::TIME >= TIME '13:00' AND TRADINGTIME::TIME < TIME '15:15'
         THEN 'continuous_afternoon' END
"""


# Response targets use the same continuous trading session as the source episode.
def within_session(clock, session):
    return f"""(
        ({session} = 'continuous_morning' AND {clock} >= 34200000 AND {clock} < 41400000)
        OR ({session} = 'continuous_afternoon' AND {clock} >= 46800000 AND {clock} < 54900000)
    )"""


def document(path):
    return json.loads(path.read_text())


def payload(artifact):
    return unquote(urlsplit(artifact["uri"]).path)


def rows(connection, sql, *params):
    result = connection.execute(sql, params)
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def create_app(event_root, trend_root, market_root):
    app = FastAPI(title="QuantSage Q1 Observation", docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    trends = {
        path.stem.split(".")[-1]: result
        for path in sorted((trend_root / "resolved").glob("regime_result.*.json"))
        if (result := document(path))["status"] == "COMPLETE"
    }
    runs = {}
    contracts = set(trends)
    for path in sorted(
        event_root.glob("artifacts/runs/*/stages/*/artifacts/episodes/manifest.json")
    ):
        manifest = document(path)
        instruments = manifest["partition_keys"]["instruments"].split(",")
        contracts.update(instruments)
        run_doc = document(path.parent.parent / "manifest/payload.json")
        config = run_doc["config"]
        step = int(config["sampling"]["interval"].removesuffix("ns")) / 1e9
        runs[manifest["run_id"]] = {
            "path": str(path.with_name("payload")),
            "instruments": instruments,
            "items": run_doc["selected_items"],
            "step": step,
            "rows": manifest["row_count"],
            "hash": manifest["content_hash"],
        }

    @app.get("/")
    def index():
        return FileResponse(UI / "index.html")

    @app.get("/viewer.js")
    def viewer_js():
        return FileResponse(UI / "viewer.js", media_type="text/javascript")

    @app.get("/plotly.js")
    @lru_cache(maxsize=1)
    def plotly_js():
        return Response(get_plotlyjs(), media_type="text/javascript")

    def require_contract(contract):
        if contract not in contracts:
            raise HTTPException(404, "找不到该合约")

    def event_run(contract, run):
        info = runs.get(run)
        if info is None or contract not in info["instruments"]:
            raise HTTPException(404, "该合约没有这份事件运行")
        return info

    def trend_data(contract):
        return trends.get(contract, {}).get("artifacts", {})

    def quote_paths():
        return sorted(
            str(path) for path in market_root.glob("year=2025/month=0[123]/part-0.parquet")
        )

    @lru_cache(maxsize=64)
    def event_groups(contract, path):
        with duckdb.connect(config={"threads": "2"}) as connection:
            return rows(
                connection,
                """
                SELECT DISTINCT item_id, event_type, direction FROM read_parquet(?)
                WHERE instrument_id = ? AND new_start_in_scope
                ORDER BY item_id, event_type, direction
            """,
                path,
                contract,
            )

    @app.get("/api/catalog")
    def catalog():
        return {
            "contracts": sorted(contracts),
            "runs": {
                key: {field: value for field, value in run.items() if field != "path"}
                for key, run in runs.items()
            },
            "trend_runs": {key: run["run_id"] for key, run in trends.items()},
        }

    @app.get("/api/dates")
    @lru_cache(maxsize=32)
    def dates(contract: str, run: str = ""):
        require_contract(contract)
        info = event_run(contract, run) if run else None
        market_files = quote_paths()
        trend = trend_data(contract)
        with duckdb.connect(config={"threads": "2"}) as connection:
            quote_dates = (
                rows(
                    connection,
                    """
                SELECT DISTINCT TRADINGDATE::VARCHAR AS day FROM read_parquet(?)
                WHERE SYMBOL = ? ORDER BY day
            """,
                    market_files,
                    contract,
                )
                if market_files
                else []
            )
            event_dates = (
                rows(
                    connection,
                    """
                SELECT trade_date AS day, count(*) AS events FROM read_parquet(?)
                WHERE instrument_id = ? GROUP BY day
            """,
                    info["path"],
                    contract,
                )
                if info
                else []
            )
            state_dates = (
                rows(
                    connection,
                    """
                SELECT trade_date AS day, count(*) AS grid_points,
                       count(confirmed_state) AS confirmed,
                       count(*) FILTER (status = 'MODEL_UNAVAILABLE') AS no_model
                FROM read_parquet(?) GROUP BY day
            """,
                    payload(trend["states"]),
                )
                if trend
                else []
            )
        days = {row["day"]: row for row in quote_dates}
        for row in event_dates + state_dates:
            days.setdefault(row["day"], {}).update(row)
        return [days[key] for key in sorted(days)]

    @app.get("/api/replay")
    @lru_cache(maxsize=24)
    def replay(contract: str, day: str = Query(pattern=r"^2025-0[123]-[0-3][0-9]$"), run: str = ""):
        require_contract(contract)
        info = event_run(contract, run) if run else None
        trend = trend_data(contract)
        month_file = market_root / f"year=2025/month={day[5:7]}/part-0.parquet"
        with duckdb.connect(config={"threads": "2"}) as connection:
            quotes = (
                rows(
                    connection,
                    f"""
                SELECT "UNIX" AS ms, ({SESSION}) AS session,
                       BUYPRICE01::DOUBLE AS bid, SELLPRICE01::DOUBLE AS ask,
                       BUYVOLUME01::DOUBLE AS bid_size, SELLVOLUME01::DOUBLE AS ask_size
                FROM read_parquet(?) WHERE SYMBOL = ? AND TRADINGDATE = ?
                    AND session IS NOT NULL AND BUYPRICE01 > 0 AND SELLPRICE01 >= BUYPRICE01
                QUALIFY row_number() OVER (
                    PARTITION BY ms ORDER BY source_file DESC, source_row DESC
                ) = 1
                ORDER BY ms
            """,
                    str(month_file),
                    contract,
                    day,
                )
                if month_file.is_file()
                else []
            )
            events = (
                rows(
                    connection,
                    f"""
                SELECT {EVENT_FIELDS} FROM read_parquet(?)
                WHERE instrument_id = ? AND trade_date = ? ORDER BY trigger_time, episode_id
            """,
                    info["path"],
                    contract,
                    day,
                )
                if info
                else []
            )
            states = (
                rows(
                    connection,
                    """
                SELECT epoch_ms(event_time) AS ms, session_id, model_ref, raw_state,
                       confirmed_state, filtered_probabilities, status
                FROM read_parquet(?) WHERE trade_date = ? ORDER BY event_time
            """,
                    payload(trend["states"]),
                    day,
                )
                if trend
                else []
            )
            transitions = (
                rows(
                    connection,
                    """
                SELECT epoch_ms(candidate_start_time) AS candidate_ms,
                       epoch_ms(confirmed_time) AS confirmed_ms, previous_state, new_state,
                       epoch_ms(detected_time) AS detected_ms, probability
                FROM read_parquet(?) WHERE trade_date = ? ORDER BY confirmed_time
            """,
                    payload(trend["transitions"]),
                    day,
                )
                if trend
                else []
            )
        model = {}
        threshold = None
        if trend:
            manifest = document(Path(payload(trend["manifest"])))
            label_maps = {
                value["model_ref"]: value["label_map"]
                for value in manifest["models"].values()
                if value.get("model_ref") and value.get("label_map")
            }
            model = manifest["models"].get(day, {})
            threshold = manifest["config"]["transition_confirmation"]["probability_threshold"]
            for state in states:
                labels = label_maps.get(state["model_ref"], {})
                state["probabilities"] = {
                    labels[str(index)]: value
                    for index, value in enumerate(state.pop("filtered_probabilities"))
                    if str(index) in labels
                }
        return {
            "quotes": quotes,
            "events": events,
            "states": states,
            "transitions": transitions,
            "event_groups": event_groups(contract, info["path"]) if info else [],
            "status_counts": Counter(state["status"] for state in states),
            "model_status": model.get("status"),
            "model_reason": model.get("reason"),
            "threshold": threshold,
        }

    @app.get("/api/response")
    @lru_cache(maxsize=64)
    def event_response(contract: str, run: str, item: str, event_type: str, direction: str):
        require_contract(contract)
        info = event_run(contract, run)
        if item not in info["items"]:
            raise HTTPException(422, "请从该运行选择一个特征")
        files = quote_paths()
        if not files:
            raise HTTPException(404, "缺少 Q1 行情 Parquet 文件")
        tick = TICKS[contract.rstrip("0123456789")]
        anchor_in_session = within_session("(e.anchor + 28800000) % 86400000", "e.session")
        target_in_session = within_session(
            "(anchor + offset_s * 1000 + 28800000) % 86400000", "session"
        )
        with duckdb.connect(config={"threads": "2"}) as connection:
            population = rows(
                connection,
                """
                SELECT count(*) AS episodes,
                       count(*) FILTER (detected_time IS NULL) AS trigger_fallback
                FROM read_parquet(?) WHERE instrument_id = ? AND item_id = ?
                    AND event_type = ? AND direction = ? AND new_start_in_scope
            """,
                info["path"],
                contract,
                item,
                event_type,
                direction,
            )[0]
            series = rows(
                connection,
                f"""
                WITH events AS (
                    SELECT episode_id, trade_date, split_part(session_id, ':', 3) AS session,
                         epoch_ms(coalesce(detected_time, trigger_time)) AS anchor
                    FROM read_parquet(?)
                    WHERE instrument_id = ? AND item_id = ? AND event_type = ?
                          AND direction = ? AND new_start_in_scope
                ), quotes AS MATERIALIZED (
                    SELECT TRADINGDATE::VARCHAR AS day, ({SESSION}) AS session,
                           "UNIX" AS ms,
                           (BUYPRICE01 + SELLPRICE01)::DOUBLE / 2 AS mid
                    FROM read_parquet(?) WHERE SYMBOL = ? AND session IS NOT NULL
                        AND BUYPRICE01 > 0 AND SELLPRICE01 >= BUYPRICE01
                    QUALIFY row_number() OVER (
                        PARTITION BY day, ms ORDER BY source_file DESC, source_row DESC
                    ) = 1
                ), anchored AS (
                    SELECT e.*, q.mid AS base
                    FROM events e ASOF LEFT JOIN quotes q
                    ON e.trade_date = q.day AND e.session = q.session AND e.anchor >= q.ms
                    WHERE e.anchor - q.ms <= 5000
                        AND {anchor_in_session}
                ), targets AS (
                    SELECT e.*, offset_s, anchor + offset_s * 1000 AS target
                    FROM anchored e CROSS JOIN range(-120, 121, 5) AS offsets(offset_s)
                    WHERE {target_in_session}
                ), matched AS (
                    SELECT offset_s, (q.mid - e.base) / ? AS move
                    FROM targets e ASOF LEFT JOIN quotes q
                    ON e.trade_date = q.day AND e.session = q.session AND e.target >= q.ms
                    WHERE e.target - q.ms <= 5000
                )
                SELECT offsets.offset_s AS offset_s, count(move) AS n, median(move) AS median,
                       quantile_cont(move, .25) AS q25, quantile_cont(move, .75) AS q75
                FROM range(-120, 121, 5) AS offsets(offset_s)
                LEFT JOIN matched USING (offset_s) GROUP BY offsets.offset_s ORDER BY offsets.offset_s
            """,
                info["path"],
                contract,
                item,
                event_type,
                direction,
                files,
                contract,
                tick,
            )
        return {"series": series, "tick_size": tick, **population}

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8775)
    parser.add_argument("--market-root", type=Path, default=MARKET)
    parser.add_argument(
        "--events-root", type=Path, default=RESEARCH / "treasury_q1_events_20261113"
    )
    parser.add_argument("--trends-root", type=Path, default=RESEARCH / "trend60_pct_return_v2")
    args = parser.parse_args()
    uvicorn.run(
        create_app(args.events_root, args.trends_root, args.market_root),
        host="127.0.0.1",
        port=args.port,
    )


if __name__ == "__main__":
    main()
