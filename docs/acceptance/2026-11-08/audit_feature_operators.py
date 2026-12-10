"""Read-only operator audit; optional --output writes the JSON evidence only.

Run from the repository root with PYTHONPATH=. and python -B.
Synthetic observations exercise the 50 snapshot and 384 implemented business
definitions. Expected numbers are calculated directly from the specification,
without calling production formula/window helpers. This is not a market Run.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from quantsage_discovery.research.business_windows import (
    business_catalog_entries,
    business_template_documents,
    compute_business_window,
)
from quantsage_discovery.research.feature_schemas import normalize_duration
from quantsage_discovery.research.l2_primitives import _compute_value, snapshot_catalog_entries
from quantsage_discovery.research.providers import make_feature_values_table
from quantsage_discovery.research.statistical_windows import compute_statistical_window

START = datetime(2025, 1, 6, 1, 30, tzinfo=UTC)
TIMES = [0, 0.7, 1, 2.8, 3, 5, 10, 61, 301, 601, 901, 1801, 3601, 3662]
TICK = Decimal('0.005')
PARTITION = {
    'exchange': 'CFFEX', 'instrument_id': 'T2503', 'trade_date': '2025-01-06',
    'session_id': 'audit_session', 'start': START.isoformat(),
    'end': (START + timedelta(seconds=3663)).isoformat(),
}


def table(values, times=TIMES):
    return make_feature_values_table([
        {**{k: PARTITION[k] for k in ('instrument_id', 'trade_date', 'session_id')},
         'event_time': START + timedelta(seconds=t), 'available_time': None, 'value': v}
        for t, v in zip(times, values, strict=True)
    ])


def context(gaps=()):
    return {
        'session_start': START.isoformat(), 'authorized_start': START.isoformat(),
        'dependency_fields': {role: {'bid_price_1', 'ask_price_1', 'BUYVOL', 'SELLVOL'}
                              for role in ('input', 'buy', 'sell', 'buy_reset', 'sell_reset',
                                           'volume', 'depth', 'mid', 'tick')},
        'gap_events': list(gaps), 'gap_manifest_ref': None, 'warning_flags': {},
    }


def feature(name, lookback, parameters=None):
    return {'template_ref': f'business_{name}@2.0.0', 'parameters': parameters or {},
            'time_policy': {'lookback': normalize_duration(lookback, 'L'),
                            'max_endpoint_age': normalize_duration('3600s', 'age')}}


def fixture():
    rows = []
    for i, t in enumerate(TIMES):
        row = {**{k: PARTITION[k] for k in ('instrument_id', 'trade_date', 'session_id')},
               'event_time': START + timedelta(seconds=t),
               'BUYVOL': Decimal(100 + 4*i + i*i), 'SELLVOL': Decimal(200 + 3*i),
               'volume_increment': Decimal(1 + i % 4)}
        bid = Decimal(100) + TICK * (i % 5)
        ask = bid + TICK * (1 + i % 3)
        for level, (bd, ad) in enumerate(zip([0, 1, 2, 4, 7], [0, 1, 3, 5, 8]), 1):
            row[f'bid_price_{level}'] = bid - TICK * bd
            row[f'ask_price_{level}'] = ask + TICK * ad
            row[f'bid_size_{level}'] = Decimal(2 + (i + level) % 7)
            row[f'ask_size_{level}'] = (row[f'bid_size_{level}'] if i % 3 == 0
                                      else Decimal(3 + (2*i + level) % 5))
        rows.append(row)
    return rows


def reference_snapshot(name, params, row):
    bp = [row[f'bid_price_{i}'] for i in range(1, 6)]
    ap = [row[f'ask_price_{i}'] for i in range(1, 6)]
    bs = [row[f'bid_size_{i}'] for i in range(1, 6)]
    ass = [row[f'ask_size_{i}'] for i in range(1, 6)]
    ref = (sum(bs) + sum(ass)) / 2
    if name == 'spread_ticks':
        return float((ap[0] - bp[0]) / TICK)
    if name in {'obi_snapshot', 'wobi_snapshot', 'min_coverage_snapshot',
                'capacity_imb_snapshot'}:
        d = int(params['space'][1:])
        db = [(bp[0] - p) / TICK for p in bp]
        da = [(p - ap[0]) / TICK for p in ap]
        # d0 explicitly means touch only, including in a tied-price book.
        bi = [0] if d == 0 else [i for i in range(5) if db[i] <= d]
        ai = [0] if d == 0 else [i for i in range(5) if da[i] <= d]
        b, a = sum(bs[i] for i in bi), sum(ass[i] for i in ai)
        if name == 'wobi_snapshot':
            b = sum(bs[i] / (1 + db[i]) for i in bi)
            a = sum(ass[i] / (1 + da[i]) for i in ai)
        if name in {'obi_snapshot', 'wobi_snapshot'}:
            return float((b - a) / (b + a)) if b + a else None
        q = Decimal(params['size'][1:]) / 100 * ref
        if name == 'min_coverage_snapshot':
            return float(min(Decimal(1), b/q, a/q))
        return float((min(b, q) - min(a, q)) / (min(b, q) + min(a, q)))
    q = Decimal(params['size'][1:]) / 100 * ref
    if min(sum(bs), sum(ass)) < q:
        return None

    def cost(prices, sizes):
        cumulative = Decimal(0)
        notional = Decimal(0)
        for p, s in zip(prices, sizes, strict=True):
            amount = min(s, q - cumulative)
            notional += p * amount
            cumulative += amount
            if cumulative == q:
                return notional / q, p
        raise AssertionError('fixture coverage')

    buy, buy_last = cost(ap, ass)
    sell, sell_last = cost(bp, bs)
    if name == 'size_spread_snapshot':
        return float((buy - sell) / TICK)
    if name == 'fill_dist_asym_snapshot':
        db, ds = (buy_last-ap[0])/TICK, (bp[0]-sell_last)/TICK
        return float((db-ds)/(1+db+ds))
    mid = (bp[0]+ap[0])/2
    return float((buy + sell - 2*mid)/(buy-sell))


def run():
    rows = fixture()
    snapshots, actual_snapshots = {}, {}
    snapshot_checks = business_checks = 0
    for entry in snapshot_catalog_entries():
        name = entry['template_ref'].split('@')[0].removeprefix('l2_')
        expected = [reference_snapshot(name, entry['parameters'], r) for r in rows]
        actual = [_compute_value(name, entry['parameters'], r, TICK,
                                previous_valid_time=None, previous_event_time=None,
                                previous_buy=None, previous_sell=None)[0] for r in rows]
        for a, e in zip(actual, expected, strict=True):
            assert (a is None and e is None) or (
                a is not None and e is not None and math.isclose(a, e, rel_tol=1e-10, abs_tol=1e-10)
            ), (entry['factor_name'], a, e)
            snapshot_checks += 1
        snapshots[(name, tuple(entry['parameters'].items()))] = expected
        actual_snapshots[(name, tuple(entry['parameters'].items()))] = actual
    mid = [float((r['bid_price_1']+r['ask_price_1'])/2) for r in rows]
    depth = [float(sum(r[f'{side}_size_{j}'] for side in ('bid', 'ask')
                       for j in range(1, 6))/2) for r in rows]
    streams = {'buy': [float(r['BUYVOL']) for r in rows],
               'sell': [float(r['SELLVOL']) for r in rows],
               'volume': [float(r['volume_increment']) for r in rows],
               'depth': depth, 'mid': mid, 'tick': [float(TICK)]*len(rows),
               'buy_reset': [0.0]*len(rows), 'sell_reset': [0.0]*len(rows)}
    pending = 0
    for entry in business_catalog_entries():
        if entry['status'] == 'pending_semantics':
            pending += 1
            continue
        name = entry['factor_name'].split('__')[0]
        h = entry['lookback']
        seconds = float(h[:-1]) * {'s': 1, 'm': 60}[h[-1]]
        f = feature(name, h, entry['parameters'])
        if entry['family'] <= 'F06':
            primitive = name if name == 'spread_ticks' else name + '_snapshot'
            key = (primitive, tuple(entry['parameters'].items()))
            raw = snapshots[key]
            inputs = {'input': {'table': table(actual_snapshots[key])}}
        else:
            inputs = {k: {'table': table(v)} for k, v in streams.items()}
        output = compute_business_window(f, inputs, PARTITION, context=context())
        for i, (t, a) in enumerate(zip(TIMES, output.values['value'].to_pylist(), strict=True)):
            e = None
            if t >= seconds:
                selected = [j for j, u in enumerate(TIMES) if t-seconds < u <= t]
                endpoint = max(j for j, u in enumerate(TIMES) if u <= t-seconds)
                if entry['family'] <= 'F06':
                    vals = [raw[j] for j in selected if raw[j] is not None]
                    e = sum(vals)/len(vals) if vals else None
                elif name == 'active_flow_imb':
                    b = streams['buy'][i]-streams['buy'][endpoint]
                    s = streams['sell'][i]-streams['sell'][endpoint]
                    e = (b-s)/(b+s) if b+s else None
                elif name == 'volume_to_depth':
                    e = sum(streams['volume'][j] for j in selected)/(sum(depth[j] for j in selected)/len(selected))
                elif name == 'mid_move_ticks':
                    e = (mid[i]-mid[endpoint])/float(TICK)
                else:
                    net = (streams['buy'][i]-streams['buy'][endpoint]
                           -streams['sell'][i]+streams['sell'][endpoint])
                    mean_depth = sum(depth[j] for j in selected)/len(selected)
                    if net:
                        e = math.copysign(1, net)*(mid[i]-mid[endpoint])/float(TICK)/(abs(net)/mean_depth+1e-12)
            assert (a is None and e is None) or (
                a is not None and e is not None and math.isclose(a, e, rel_tol=1e-9, abs_tol=1e-9)
            ), (entry['factor_name'], t, a, e)
            business_checks += 1

    gap = {'event_id': 'gap-before-nominal-start', 'event_kind': 'QUARANTINED_RECORD',
           'certainty': 'OBSERVED', **{k: PARTITION[k] for k in ('exchange', 'instrument_id', 'trade_date', 'session_id')},
           'start_time': START+timedelta(seconds=9), 'end_time': START+timedelta(seconds=9),
           'boundary': 'point', 'affected_fields': ['bid_price_1'],
           'reason_codes': ['INVALID_L1_BOOK'], 'evidence_record_id': 'bad-record'}
    partition = {**PARTITION, 'start': (START+timedelta(seconds=20)).isoformat(),
                 'end': (START+timedelta(seconds=21)).isoformat()}
    f = feature('mid_move_ticks', '10s')
    f['time_policy']['max_endpoint_age'] = normalize_duration('5s', 'age')
    out = compute_business_window(f, {'mid': {'table': table([100, 101], [8, 20])},
                                     'tick': {'table': table([0.005, 0.005], [8, 20])}},
                                  partition, context=context([gap]))
    # Record observed defects; these assertions preserve the reproduction,
    # rather than passing off an incorrect result as a scientific success.
    assert out.values['value'].to_pylist() == [200.0]
    assert out.audit['invalid_reason'].to_pylist() == [None]
    sf = {'metric_ref': 'stat.mean@2.0.0',
          'time_policy': {'profile_window': normalize_duration('5s', 'W')},
          'sampling': {k: normalize_duration(v, k) for k, v in
                       {'interval': '1s', 'evaluation_stride': '5s', 'max_feature_age': '5s'}.items()}}
    sgap = {**gap, 'start_time': START+timedelta(seconds=4.5),
            'end_time': START+timedelta(seconds=4.5)}
    sp = {**PARTITION, 'start': (START+timedelta(seconds=10)).isoformat(),
          'end': (START+timedelta(seconds=11)).isoformat()}
    sout = compute_statistical_window(sf, {'table': table([0, 1, 2, 3, 7, 8, 9, 10], [0, 1, 2, 3, 7, 8, 9, 10])},
                                      sp, {'session_start': START.isoformat()}, gap_context=context([sgap]))
    assert sout.values['value'].to_pylist() == [7.4]
    assert sout.audit['invalid_reason'].to_pylist() == [None]
    f12_streams = {
        'buy': [100, 110, 130], 'sell': [200, 205, 210],
        'buy_reset': [0, 0, 0], 'sell_reset': [0, 0, 0],
        'volume': [1, 1, 1], 'depth': [10, 10, 10],
        'mid': [100, 101, 102], 'tick': [0.005, 0.005, 0.005],
    }
    f12_inputs = {k: {'table': table(v, [0, 10, 20])} for k, v in f12_streams.items()}
    f12_feature = feature('flow_impact_eff', '10s')
    valid_f12 = compute_business_window(f12_feature, f12_inputs, partition, context=context())
    f12_inputs['volume'] = {'table': table([1, 1, None], [0, 10, 20])}
    invalid_f12 = compute_business_window(f12_feature, f12_inputs, partition, context=context())
    assert math.isclose(valid_f12.values['value'].to_pylist()[0], 133.33333333324444)
    assert invalid_f12.values['value'].to_pylist() == [None]
    assert invalid_f12.audit['invalid_reason'].to_pylist() == ['NO_VALID_OBSERVATIONS']
    units = {x['template_id']: x['unit'] for x in business_template_documents()}
    return {
        'scope': 'synthetic formula checks and edge-case reproductions; no real market Run',
        'source_sha256': {
            name: hashlib.sha256(Path(name).read_bytes()).hexdigest()
            for name in [
                'quantsage_discovery/research/l2_primitives.py',
                'quantsage_discovery/research/business_windows.py',
                'quantsage_discovery/research/statistical_windows.py',
                'quantsage_discovery/research/statistical_backends.py',
            ]
        },
        'snapshot_definitions_checked': 50, 'snapshot_value_comparisons': snapshot_checks,
        'business_definitions_checked': 384, 'business_value_comparisons': business_checks,
        'pending_business_definitions_not_numerically_checked': pending,
        'normal_case_formula_comparison': 'PASS',
        'confirmed_defects': {
            'F11_asof_crosses_known_gap_before_nominal_start': {
                'nominal_start_second': 10, 'matched_endpoint_second': 8, 'gap_second': 9,
                'actual_value': 200.0, 'actual_invalid_reason': None,
                'expected': 'NA with KNOWN_SOURCE_GAP covering the actual as-of dependency'},
            'statistical_asof_crosses_known_gap_before_first_sample_cell': {
                'first_sample_second': 6, 'matched_observation_second': 3, 'gap_second': 4.5,
                'actual_mean': 7.4, 'actual_invalid_reason': None,
                'expected': 'NA with KNOWN_SOURCE_GAP covering the actual as-of dependency'},
            'F10_unit': {'declared': units['business_volume_to_depth'], 'expected': 'dimensionless ratio of source-size quantities'},
            'F12_unit': {'declared': units['business_flow_impact_eff'], 'expected': 'ticks per dimensionless normalized flow'},
            'F12_unnecessary_interval_volume_dependency': {
                'valid_volume_control': valid_f12.values['value'].to_pylist()[0],
                'missing_volume_actual_value': None,
                'actual_invalid_reason': 'NO_VALID_OBSERVATIONS',
                'expected': 'Same numerical value: interval TRADEVOLUME is absent from the F12 formula; existing Step04 dependency contract conflicts with the formula',
            },
        },
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    result = run()
    text = json.dumps(result, indent=2, ensure_ascii=False) + '\n'
    if args.output:
        args.output.write_text(text)
    print(text, end='')
