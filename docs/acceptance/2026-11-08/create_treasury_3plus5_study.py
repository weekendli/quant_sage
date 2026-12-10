"""Prepare/register the approved Study and FeatureSet; never submit a Run.

Run from the repository root with PYTHONPATH=. and the research environment.
--prepare writes immutable scoped source/config files and validates them locally.
--register uses the existing owner socket and writes read-back/plan evidence.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
from pathlib import Path
from urllib.parse import unquote, urlparse

from quantsage_discovery.research import business_windows, l2_primitives, statistical_windows
from quantsage_discovery.research.onboarding_adapter import OnboardingDataSourceReader
from quantsage_discovery.research.rpc import rpc_call
from quantsage_discovery.research.schemas import canonical_json, validate_source_document

ROOT = Path('/data/src/quant_sage')
OUT = ROOT / 'artifacts/research/studies/treasury_2025_3plus5'
BASE = ROOT / 'artifacts/step02/adapters/step02-02a-20261107-r3/cffex_treasury_l2-v2'
DATABASE = ROOT / 'artifacts/research/registry.duckdb'
SOCKET = Path('/run/quantsage-research/owner.sock')
SOURCE_ID = 'cffex_treasury_l2_20250106_20250115'
STUDY_ID = 'treasury_2025_3plus5_low_redundancy'
FEATURE_SET_VERSION = 2
ACTOR = {'kind': 'agent', 'id': 'codex'}


def read(path):
    return json.loads(Path(path).read_text())


def write(path, value):
    path = Path(path)
    payload = json.dumps(value, ensure_ascii=False, indent=2) + '\n'
    if path.exists():
        if read(path) != value:
            raise RuntimeError(f'Refusing to overwrite differing existing configuration: {path}')
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(payload)


def ref(path):
    path = Path(path).resolve()
    return {'uri': path.as_uri(), 'content_hash': 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()}


def local(reference):
    return Path(unquote(urlparse(reference['uri']).path))


def call(method, params):
    response = rpc_call(DATABASE, method, params, socket_path=SOCKET, timeout=60)
    if not response.get('ok'):
        raise RuntimeError(f'{method}: {response.get("error")}')
    return response['data']


def optional(method, reference):
    response = rpc_call(DATABASE, method, {'ref': reference}, socket_path=SOCKET, timeout=60)
    if response.get('ok'):
        return response['data']
    if (response.get('error') or {}).get('code') == 'UNKNOWN_REFERENCE':
        return None
    # Existing APIs may use the exception class name as wire code.
    if 'unknown' in str(response.get('error', {})).lower():
        return None
    raise RuntimeError(f'{method}: {response.get("error")}')


def prepare():
    snapshot_path = OUT / 'selection.snapshot.json'
    selection = read(snapshot_path if snapshot_path.exists() else ROOT / 'docs/examples/treasury_low_redundancy_v1_selection.json')
    write(OUT / 'selection.snapshot.json', selection)
    dates, instruments = selection['trade_dates'], selection['instruments']
    assert len(dates) == 8 and len(instruments) == 4
    base = read(BASE / 'source.json')
    parent_index = read(BASE / 'source_index.json')
    parts = [p for p in parent_index['partitions']
             if p['instrument_id'] in instruments and p['trade_date'] in dates]
    assert len(parts) == 32
    sessions = sorted(f'CN_STOCK:{d}:{phase}' for d in dates
                      for phase in ('continuous_morning', 'continuous_afternoon'))
    policy = read(BASE / 'session_policy.json')
    intervals = [i for i in policy['intervals']
                 if i['instrument_id'] in instruments and i['trade_date'] in dates
                 and i['session_id'] in sessions]
    assert len(intervals) == 64
    calendar = read(BASE / 'calendar.json')
    assert [d for d in calendar['trading_dates'] if dates[0] <= d <= dates[-1]] == dates
    calendar['trading_dates'] = dates
    write(OUT / 'calendar.json', calendar)
    policy = {'schema_version': 'session_policy_v1',
              'session_policy_id': 'cffex_treasury_2025_3plus5_sessions',
              'sessions': sessions, 'intervals': intervals}
    write(OUT / 'session_policy.json', policy)
    metadata_path = ROOT / 'configs/reference/cffex_market_metadata_20250106_20250115.scoped.json'
    assert ref(metadata_path) == selection['metadata_preflight']['scoped_metadata_ref']
    write(OUT / 'market_metadata.json', read(metadata_path))

    def scope(chosen_days):
        relevant = [i for i in intervals if i['trade_date'] in chosen_days]
        return {'instruments': instruments,
                'start': min(i['start'] for i in relevant),
                'end': max(i['end'] for i in relevant),
                'session_filter': sorted({i['session_id'] for i in relevant})}

    scopes = {'all': scope(dates), 'calibration': scope(dates[:3]), 'observation': scope(dates[3:])}
    split_refs = {}
    for label, chosen in [('all', dates), ('calibration', dates[:3]), ('observation', dates[3:])]:
        split = {'schema_version': 'split_manifest_v1',
                 'split_id': f'treasury_2025_3plus5_{label}_v1',
                 'role': {'all': 'research_only', 'calibration': 'discovery',
                          'observation': 'development'}[label],
                 'method': 'chronological_3plus5', 'status': 'frozen',
                 'source_data_snapshot_id': parent_index['data_snapshot_id'],
                 'source_date_range': {'start': chosen[0], 'end': chosen[-1]},
                 'allowed_stages': [3, 4, 5],
                 'fitting_allowed': label == 'calibration',
                 'hypothesis_stages_allowed': False,
                 'read_ranges': [scopes[label]],
                 'notes': ['Research-only availability. Observation dates are not final holdout.',
                           'Fit/feature selection only on calibration dates under the registered screening rule.',
                           'No computation is authorized or submitted by this setup script.']}
        write(OUT / f'split_{label}.json', split)
        split_refs[label] = ref(OUT / f'split_{label}.json')
    access = {'schema_version': 'access_policy_v1',
              'access_policy_id': 'treasury_2025_3plus5_research',
              'allowed_uses': ['research'], 'split_refs': list(split_refs.values())}
    write(OUT / 'access_policy.json', access)
    provenance = {'schema_version': 'scoped_source_provenance_v1',
                  'parent_source_ref': 'cffex_treasury_l2_full79@2',
                  'parent_source_document_ref': ref(BASE / 'source.json'),
                  'parent_source_index_ref': ref(BASE / 'source_index.json'),
                  'trade_dates': dates, 'instruments': instruments,
                  'session_ids': sessions, 'partition_count': 32, 'session_interval_count': 64,
                  'quote_rows_in_parent_day_files_including_other_phases': sum(p['row_count'] for p in parts),
                  'note': 'Quotes are unchanged frozen whole-day Parquet refs; reader and policies constrain continuous sessions. Gap summary is inherited parent-snapshot evidence, not scoped counts.'}
    write(OUT / 'scope_provenance.json', provenance)
    index = copy.deepcopy(parent_index)
    index['partitions'] = parts
    index['session_policy'] = ref(OUT / 'session_policy.json')
    write(OUT / 'source_index.json', index)
    gap = read(BASE / 'gap_manifest.json')
    gap['adapter_evidence']['source_index'] = ref(OUT / 'source_index.json')
    gap['adapter_evidence']['session_policy'] = ref(OUT / 'session_policy.json')
    gap['adapter_evidence']['scope_provenance'] = ref(OUT / 'scope_provenance.json')
    # Preserve original full-snapshot summary/provenance; gap events themselves
    # remain frozen and are filtered by contract/date/session at read time.
    write(OUT / 'gap_manifest.json', gap)
    quality = {'schema_version': 'scoped_quality_reference_v1',
               'parent_quality_ref': base['quality_ref'],
               'scope_provenance_ref': ref(OUT / 'scope_provenance.json'),
               'research_only': True, 'availability_status': 'unverified',
               'metadata_provenance': 'user_supplied_scoped_rules',
               'note': 'Parent quality counts are not represented as scoped counts. No new scientific feature computation.'}
    write(OUT / 'quality_summary.json', quality)
    source = copy.deepcopy(base)
    source.update({'source_id': SOURCE_ID, 'version': 1,
                   'name': 'CFFEX treasury L2: 2025-01-06..15, 3 calibration + 5 observation days',
                   'instruments': instruments, 'created_by': ACTOR,
                   'coverage': {'partitioning': 'trade_date_v1', 'partitions': [
                       {**p, 'session_ids': [s for s in p['session_ids'] if s in sessions]}
                       for p in base['coverage']['partitions']
                       if p['instrument_id'] in instruments and p['trade_date'] in dates]}})
    for key, name in [('calendar_ref', 'calendar.json'), ('session_policy_ref', 'session_policy.json'),
                      ('access_policy_ref', 'access_policy.json'), ('market_metadata_ref', 'market_metadata.json'),
                      ('gap_manifest_ref', 'gap_manifest.json'), ('quality_ref', 'quality_summary.json')]:
        source[key] = ref(OUT / name)
    parent_manifest = read(BASE / 'data_source_manifest.json')
    quote_refs = [{'uri': p['artifact_ref']['uri'], 'content_hash': p['artifact_ref']['content_hash']} for p in parts]
    data_refs = [*parent_manifest['data_artifacts'], *quote_refs,
                 ref(OUT / 'source_index.json'), ref(OUT / 'scope_provenance.json')]
    content_hash = 'sha256:' + hashlib.sha256(canonical_json(data_refs).encode()).hexdigest()
    source['content_hash'] = content_hash
    manifest = {'schema_version': 'data_source_manifest_v1', 'source_id': SOURCE_ID,
                'version': 1, 'content_hash': content_hash, 'data_artifacts': data_refs,
                'bindings': {k: source[k] for k in ['schema_ref', 'calendar_ref', 'session_policy_ref',
                             'access_policy_ref', 'market_metadata_ref', 'gap_manifest_ref', 'quality_ref']}}
    write(OUT / 'data_source_manifest.json', manifest)
    source['manifest_ref'] = ref(OUT / 'data_source_manifest.json')
    validate_source_document(source)
    write(OUT / 'source.json', source)
    reader = OnboardingDataSourceReader(source)
    for instrument in instruments:
        for day in dates:
            assert reader.tick_size(instrument, day) is not None
    try:
        reader.partition('T2503', '2025-01-03')
    except Exception:
        pass
    else:
        raise AssertionError('Scoped source index exposed an outside date')
    draft = read(ROOT / 'docs/examples/treasury_low_redundancy_v1.feature_set.json')
    draft['version'] = FEATURE_SET_VERSION
    draft['parent_ref'] = f'{draft["feature_set_id"]}@1'
    draft['change_reason'] = 'Create with refreshed owner unit resolution; supersede unexecuted v1 whose statistical units remained source_unit.'
    write(OUT / f'feature_set.v{FEATURE_SET_VERSION}.draft.json', draft)
    fs_ref = f'{draft["feature_set_id"]}@{draft["version"]}'
    budget = selection['execution_preflight']['proposed_planner_budget']
    study = {'schema_version': 'study_v1', 'study_id': STUDY_ID,
             'name': '国债期货低冗余特征探索：3日校准 + 5日观察',
             'objective': 'Generate 16 interpretable candidates; reduce redundancy using only calibration dates; observe the frozen selected set over five subsequent trading days. No predictive or trading claims.',
             'status': 'active', 'source_refs': [f'{SOURCE_ID}@1'],
             'feature_set_refs': [fs_ref], 'default_feature_set_ref': fs_ref,
             'default_scope': scopes['all'],
             'backlog': [{'feature_set_ref': fs_ref, 'item_id': item_id, 'priority': i+1,
                          'state': 'active', 'reason': 'Research target; structural priority order, empirical correlation not measured.'}
                         for i, item_id in enumerate(selection['target_item_ids'])]
                        + [{'feature_set_ref': fs_ref, 'item_id': item_id, 'priority': 17+i,
                            'state': 'parked', 'reason': 'Dependency only; compute as required, exclude from search matrix.'}
                           for i, item_id in enumerate(selection['dependency_item_ids'])],
             'limits': {'allowed_steps': [3, 4, 5], 'allowed_scope': [scopes['all']], 'budget': budget},
             'created_by': ACTOR, 'change_reason': 'User requested creation of Study and FeatureSet from the approved 3+5-day proposal.',
             'evaluation_guide': {'target_item_ids': selection['target_item_ids'],
                                  'dependency_item_ids': selection['dependency_item_ids'],
                                  'screening_rule': selection['screening_rule'], 'split_refs': split_refs,
                                  'source_selection_ref': ref(OUT / 'selection.snapshot.json'),
                                  'availability_mode': 'research_only'},
             'notes': '16 target dimensions and 10 dependency items. Empirical low correlation has not been established. Setup/plan only; no Run submitted.',
             'tags': ['treasury_futures', 'l2', 'low_redundancy', 'research_only', '2025_3plus5']}
    write(OUT / 'study.configuration.json', study)
    return source, draft, study, selection, split_refs, scopes


def register():
    source, draft, study, selection, split_refs, scopes = prepare()
    providers = [l2_primitives.provider_document(), business_windows.provider_document(), statistical_windows.provider_document()]
    templates = [*l2_primitives.primitive_template_documents(), *business_windows.business_template_documents(), statistical_windows.statistical_template_document()]
    required_templates = {i['recipe']['template_ref'] for i in draft['items']}
    required_metrics = {m for i in draft['items'] for m in i['recipe'].get('metrics', [])}
    for category, documents, id_key in [('providers', providers, 'provider_id'),
                                       ('templates', [t for t in templates if f'{t["template_id"]}@{t["version"]}' in required_templates], 'template_id'),
                                       ('metrics', [m for m in statistical_windows.metric_documents() if f'{m["metric_id"]}@{m["version"]}' in required_metrics], 'metric_id')]:
        for document in documents:
            resource_ref = f'{document[id_key]}@{document["version"]}'
            existing = optional(f'catalog.{category}.get', resource_ref)
            if existing is None:
                call(f'catalog.{category}.register', {'document': document})
            else:
                for key, value in document.items():
                    assert existing.get(key) == value, (resource_ref, key)
    source_ref = f'{SOURCE_ID}@1'
    if optional('sources.get', source_ref) is None:
        call('sources.register', {'document': source})
    fs_ref = study['default_feature_set_ref']
    feature_set = optional('feature_sets.get', fs_ref)
    if feature_set is None:
        feature_set = call('feature_sets.save', {'document': draft})
    if feature_set['status'] != 'frozen':
        feature_set = call('feature_sets.freeze', {'ref': fs_ref, 'expected_revision': feature_set['draft_revision']})
    assert len(feature_set['resolved_items']) == 26
    feature_documents = {}
    for item in feature_set['resolved_items']:
        for output in item['outputs']:
            f = call('features.get', {'ref': output['feature_ref']})
            feature_documents[item['item_id']] = f
    assert feature_documents['volume_pressure']['unit'] == 'dimensionless'
    assert feature_documents['price_dispersion']['unit'] == 'ticks'
    assert feature_documents['depth_instability']['unit'] == 'source_size_unit'
    response = rpc_call(DATABASE, 'studies.get', {'study_id': STUDY_ID}, socket_path=SOCKET, timeout=60)
    if response.get('ok'):
        registered_study = response['data']
        if registered_study['evaluation_guide'] != study['evaluation_guide']:
            registered_study = call('studies.update', {
                'study_id': STUDY_ID, 'expected_revision': registered_study['revision'],
                'changes': {'evaluation_guide': study['evaluation_guide']}, 'actor': ACTOR,
                'reason': 'Pin the approved selection to an immutable setup snapshot rather than an editable proposal file.',
            })
    elif 'unknown' in str(response.get('error', {})).lower():
        registered_study = call('studies.create', {'document': study})
    else:
        raise RuntimeError(response)
    plans = {}
    for label in ['all', 'calibration', 'observation']:
        request = {'schema_version': 'run_request_v1', 'study_id': STUDY_ID,
                   'study_revision': registered_study['revision'], 'feature_set_ref': fs_ref,
                   'source_refs': [source_ref], 'split_ref': split_refs[label], 'scope': scopes[label],
                   'allowed_steps': [3, 4, 5], 'missing_dependencies': 'compute_within_allowed_steps',
                   'reuse_policy': 'verified_only', 'selected_item_ids': selection['target_item_ids'],
                   'budget': study['limits']['budget'], 'created_by': ACTOR}
        write(OUT / f'run_request.{label}.r{registered_study["revision"]}.json', request)
        plan = call('runs.plan', {'request': request})
        write(OUT / f'plan.{label}.r{registered_study["revision"]}.json', plan)
        plans[label] = {'status': plan['status'], 'summary': plan.get('summary'),
                        'plan_hash': plan.get('plan_hash')}
    write(OUT / 'source.registered.json', call('sources.get', {'ref': source_ref}))
    write(OUT / 'feature_set.frozen.json', call('feature_sets.get', {'ref': fs_ref}))
    write(OUT / f'study.registered.r{registered_study["revision"]}.json', call('studies.get', {'study_id': STUDY_ID}))
    write(OUT / 'feature_definitions.json', feature_documents)
    evidence = {'study_id': STUDY_ID, 'study_revision': registered_study['revision'],
                'feature_set_ref': fs_ref, 'feature_set_status': feature_set['status'],
                'source_ref': source_ref, 'target_count': 16, 'dependency_count': 10,
                'plans': plans, 'run_submitted': False, 'feature_values_computed': False,
                'database': str(DATABASE), 'owner_socket': str(SOCKET),
                'superseded_unexecuted_feature_set_ref': f'{draft["feature_set_id"]}@1',
                'supersession_reason': 'Old live owner retained source_unit placeholders; refreshed owner resolves concrete units. v1 was never used by a Study or Run.'}
    write(OUT / f'creation_receipt.r{registered_study["revision"]}.json', evidence)
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prepare', action='store_true')
    parser.add_argument('--register', action='store_true')
    args = parser.parse_args()
    if args.register:
        register()
    elif args.prepare:
        prepare()
        print(f'Prepared and validated source/config documents in {OUT}')
    else:
        parser.error('Choose --prepare or --register')
