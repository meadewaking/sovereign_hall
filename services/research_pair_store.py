"""Immutable case envelopes, private arm results and blind paired scoring."""
from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import secrets
import tempfile

from .etf_evidence_contract import digest


def load(path):
    return json.loads(Path(path).read_bytes())


def seal(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temporary = Path(f.name)
        try:
            # Preserve insertion order in captured prompts. Canonicalize only
            # the integrity digest, never the JSON later rendered to a model.
            f.write(json.dumps(value, ensure_ascii=False, allow_nan=False).encode())
            f.flush()
            os.fsync(f.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                if digest(load(path)) != digest(value):
                    raise ValueError(f'conflicting sealed artifact: {path.name}')
        finally:
            temporary.unlink(missing_ok=True)


def capture(directory, packet, raw, *, sources, settings, captured_at=None):
    now = captured_at or datetime.now().astimezone().isoformat()
    case = dict(packet=packet, first_review_raw=raw, sources=sources, captured_at=now,
                settings={k: settings[k] for k in ('research_profile', 'review_profile', 'review_source_chars',
                          'review_max_tokens', 'review_citation_wire') if k in settings})
    key = digest([packet['round_id'], packet['proposal']['ticker'], raw, packet['sources']])
    path = Path(directory) / (key + '.json')
    if path.exists():
        case['captured_at'] = load(path)['case']['captured_at']
    seal(path, {'case_id': key, 'case': case, 'sha256': digest(case)})
    return path


def read_case(path):
    env = load(path)
    if env['sha256'] != digest(env['case']):
        raise ValueError('case checksum differs')
    packet = env['case']['packet']
    if env['case_id'] != digest([packet['round_id'], packet['proposal']['ticker'],
                                 env['case']['first_review_raw'], packet['sources']]):
        raise ValueError('case identity differs')
    return env


METRICS = {'tracked_index': '跟踪标的', 'fund_name': '基金全称', 'iopv': '参考净值',
           'premium_pct': '折溢价率', 'price': '价格', 'turnover_yuan': '成交额', 'index_yield': '股息率'}


def _blind_arm(result, original_question):
    review = result.get('final_review') or {}
    resolution = result.get('answer') or {}
    questions = result.get('questions', [])
    addresses = original_question in questions
    statements = list(review.get('key_evidence', []))
    sources = result.get('shown_sources', [])
    labels = {s['id']: f'E{i}' for i, s in enumerate(sources, 1)}
    references = [{'source': labels[c['source_id']], 'text': c['quote']} for c in review.get('citations', [])]
    if resolution:
        chosen = resolution['question']
        questions = [chosen['original_text']]
        addresses = chosen['original_index'] == 0 and questions == [original_question]
        value = resolution['value']
        if isinstance(value, dict):
            statements.extend(f'{METRICS.get(k, k)} {v}' for k, v in value.items())
        elif resolution['reason_code'] == 'spread_percentage_points':
            statements.append(f'股息率差 {value} 个百分点')
        elif resolution['status'] == 'conflicting':
            statements.append('来源记录有冲突')
        elif resolution['status'] == 'unknown':
            statements.append('现有资料不足以回答原问题')
        for binding in resolution['bindings']:
            if binding.get('source_id') in labels:
                ref = {'source': labels[binding['source_id']], 'text': binding['locator']}
            else:
                ref = {'source': '提案所附行情或基金资料', 'text': f"{METRICS[binding['metric']]} {binding['value']}"}
            if ref not in references:
                references.append(ref)
    return {'run_status': result['status'], 'questions_addressed': questions, 'addresses_rubric': addresses,
            'answer': {'statements': statements, 'references': references},
            'final_review': {k: review.get(k) for k in ('action', 'direction', 'position', 'confidence',
                           'risk_flags', 'invalid_if', 'questions')},
            'evidence': [dict(source=labels[s['id']], **{k: s.get(k) for k in ('title', 'url', 'publish_time', 'content')})
                         for s in sources]}


def blind_case(directory, key, results, original_question):
    path = Path(directory) / key / 'mapping.json'
    if not path.exists():
        arms = ['control', 'candidate']
        secrets.SystemRandom().shuffle(arms)
        seal(path, dict(zip(('X', 'Y'), arms)))
    mapping = load(path)
    manifest = path.with_name('manifest.json')
    proposal = read_case(manifest)['case']['packet']['proposal'] if manifest.exists() else {}
    packet = dict(version=3, case_id=key, question=original_question,
                  screening_quote=proposal.get('screening_quote') or {},
                  arms={label: _blind_arm(results[arm], original_question) for label, arm in mapping.items()})
    seal(path.with_name('blind_v3.json'), packet)
    return packet


def score(directory, packets, labels):
    label_map = {item['case_id']: item['arms'] for item in labels}
    packet_ids = {p['case_id'] for p in packets}
    if len(packets) != len(packet_ids) or len(label_map) != len(labels) or set(label_map) != packet_ids:
        raise ValueError('exactly one blind assessment per included case required')
    only = {'candidate': 0, 'control': 0}
    wrong = dict.fromkeys(only, 0)
    critical = False
    disagreements = []
    for packet in packets:
        if packet.get('version') != 3:
            raise ValueError('re-export the blind packets with explicit answer-question bindings')
        key = packet['case_id']
        if packet != load(Path(directory) / key / 'blind_v3.json'):
            raise ValueError('blind assessment packet differs from the sealed export')
        mapping = load(Path(directory) / key / 'mapping.json')
        if set(label_map[key]) != set(mapping):
            raise ValueError('incomplete blind arm labels')
        right = {}
        for label, arm in mapping.items():
            row = label_map[key][label]
            for field in ('correct', 'false_confirmation', 'critical_error', 'proper_unknown', 'used_in_review'):
                if type(row.get(field)) is not bool:
                    raise ValueError('missing boolean assessment: ' + field)
            if not row.get('reason') or (row['correct'] and (row['false_confirmation'] or row['critical_error'])):
                raise ValueError('inconsistent or undocumented assessment')
            ok = packet['arms'][label]['run_status'] == 'completed'
            if row['correct'] and (not packet['arms'][label]['answer']['statements']
                                   or packet['arms'][label]['addresses_rubric'] is not True):
                raise ValueError('the credited answer must address the frozen evaluation question')
            if not ok and row['correct']:
                raise ValueError('a failed arm cannot answer correctly')
            right[arm] = row['correct']
            wrong[arm] += row['false_confirmation']
            critical |= arm == 'candidate' and row['critical_error']
        if right['control'] != right['candidate']:
            only[next(arm for arm in right if right[arm])] += 1
            disagreements.append({'case_id': key, 'assessments': label_map[key], 'mapping': mapping})
    n = len(packets)
    passes = n == 20 and only['candidate'] - only['control'] >= 3 and wrong['candidate'] <= wrong['control'] and not critical
    usage = {arm: [] for arm in only}
    for packet in packets:
        for arm in only:
            path = Path(directory) / packet['case_id'] / arm
            if (path / 'result.json').exists():
                usage[arm].append(dict(case_id=packet['case_id'], **load(path / 'result.json').get('usage', {})))
    return dict(n=n, only_correct=only, false_confirmation=wrong, disagreements=disagreements, usage=usage,
                screening_result='expand_validation' if passes else 'insufficient_cases' if n < 20 else 'do_not_expand',
                promotion_eligible=False)
