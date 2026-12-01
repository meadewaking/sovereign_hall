"""Question-bound ETF answers. Only program-owned receipts can supply values."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation

from .review_citations import source_spans


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     allow_nan=False).encode()).hexdigest()


def instant(value):
    stamp = datetime.fromisoformat(str(value))
    if stamp.tzinfo is None:
        raise ValueError('explicit timezone required')
    return stamp


@dataclass(frozen=True)
class QuestionSpec:
    question_id: str
    original_index: int
    original_text: str
    ticker: str
    kind: str
    required_fields: tuple
    residual: str
    comparator: str
    definition: str
    as_of: str
    decision_if_supported: str
    decision_if_refuted: str


FIELDS = {'tracked_index': '跟踪指数|跟踪标的', 'fund_name': '基金全称|基金名称',
          'iopv': 'IOPV|参考净值', 'premium_pct': '折溢价率|折溢价',
          'price': '当前价|现价', 'turnover_yuan': '当日成交额|日内成交额'}


def validate_question_plan(raw, *, original_questions, ticker, as_of):
    i = raw['original_index']
    if type(i) is not int or not 0 <= i < len(original_questions):
        raise ValueError('invalid original question index')
    text = original_questions[i]
    fields = tuple(k for k, p in FIELDS.items() if re.search(p, text, re.I))
    kind = ('index_yield_comparison' if '股息率' in text else 'fund_identity'
            if fields and set(fields) <= {'fund_name', 'tracked_index'} else
            'tradability_snapshot' if fields else 'unsupported')
    # Remove only understood clauses. A model cannot certify that a compound
    # liquidity, causality or risk question is answered by one quote field.
    residual = text
    for key in fields:
        residual = re.sub(FIELDS[key], '', residual, flags=re.I)
    residual = re.sub(re.escape(ticker) + r'|请提供|请问|请核实|请核验|该基金|该ETF|是多少|是什么|及|与|和|的|[？?、，,。:\s]', '', residual)
    comparator = str(raw.get('comparator') or '')
    definition = str(raw.get('definition') or '')
    if comparator not in text or definition not in text:
        raise ValueError('comparison terms must come from original question')
    if kind == 'index_yield_comparison':
        # Only the exact two-sided predicate is in scope; composite questions
        # retain a residual even if a yield difference can be calculated.
        simple = f'{ticker}跟踪指数的{definition}股息率是否高于{comparator}'
        residual = '' if text.rstrip('？?。') == simple else text
    branches = [raw.get(k) for k in ('decision_if_supported', 'decision_if_refuted')]
    if any(not isinstance(b, str) or not b.strip() or len(b) > 240 for b in branches):
        raise ValueError('two bounded decision consequences required')
    instant(as_of)
    return QuestionSpec(digest([ticker, i, text, as_of]), i, text, ticker, kind,
                        fields, residual, comparator, definition, as_of, *branches)


def metadata_bindings(spec, proposal):
    if proposal.get('ticker') != spec.ticker:
        raise ValueError('question and proposal identify different funds')
    quote = proposal.get('screening_quote') or {}
    snapshot = quote.get('snapshot') or {}
    identity = quote.get('fund_identity') or {}
    rows = []
    for field in spec.required_fields:
        if field in ('fund_name', 'tracked_index'):
            data, path = identity, 'screening_quote.fund_identity'
            if (data.get('ticker') != spec.ticker or data.get('purpose') != 'security_identity_only'
                    or not re.fullmatch(r'[0-9a-f]{64}', data.get('source_sha256') or '')):
                continue
            observed = available = data.get('captured_at')
            scope = 'identity_only'
        else:
            data, path = snapshot, 'screening_quote.snapshot'
            if field == 'price' and not data:
                data, path = quote, 'screening_quote'
            if (data is snapshot and data.get('ticker') != spec.ticker) or not data.get('source'):
                continue
            observed, available = data.get('quoted_at'), data.get('fetched_at')
            scope = 'tradability_only'
        try:
            when = instant(observed)
            cutoff = instant(spec.as_of)
            if not when <= instant(available) <= cutoff:
                continue
            if scope == 'tradability_only' and (cutoff - when).total_seconds() > 120:
                continue
            value = data.get(field)
            if scope == 'tradability_only':
                number = Decimal(str(value))
                if not number.is_finite() or (field != 'premium_pct' and number < 0):
                    continue
            elif not isinstance(value, str) or not value.strip():
                continue
        except (ValueError, InvalidOperation):
            continue
        rows.append(dict(metric=field, subject_id=spec.ticker, value=value, locator=f'{path}.{field}',
                         observed_at=observed, available_at=available, source_version_hash=digest(data),
                         unit={'premium_pct': '%', 'turnover_yuan': 'CNY', 'price': 'CNY', 'iopv': 'CNY'}.get(field),
                         use_scope=scope))
    return rows


def resolve_question(spec, proposal, yield_rows=(), filing_rows=()):
    bindings = metadata_bindings(spec, proposal) + list(filing_rows)
    missing = sorted(set(spec.required_fields) - {b['metric'] for b in bindings})
    status, value = 'unknown', None
    reason = 'missing_fields'
    if spec.kind == 'index_yield_comparison':
        index = next((b['value'] for b in bindings if b['metric'] == 'tracked_index'), None)
        # Yield rows are generated by a trusted original-document reader,
        # never extracted from prose supplied by the planning model.
        if index and spec.definition and spec.comparator and spec.comparator != index:
            rows = [r for r in yield_rows if r['subject_id'] in (index, spec.comparator)
                    and r['definition'] == spec.definition and r['unit'] == '%'
                    and r['observed_at'] == instant(spec.as_of).date().isoformat()]
            sides = [{Decimal(str(r['value'])) for r in rows if r['subject_id'] == subject}
                     for subject in (index, spec.comparator)]
            bindings.extend(rows)
            if any(len(side) > 1 for side in sides):
                status, reason = 'conflicting', 'source_disagreement'
            elif all(sides):
                value = str(next(iter(sides[0])) - next(iter(sides[1])))
                status, reason = 'answered', 'spread_percentage_points'
            else:
                reason = 'missing_comparable_index_value'
        else:
            reason = 'missing_index_or_comparison_terms'
    elif spec.kind != 'unsupported' and not missing:
        status, reason = 'answered', 'fields_verified'
        value = {r['metric']: r['value'] for r in bindings}
    if any(len({b['value'] for b in bindings if b['metric'] == key}) > 1 for key in spec.required_fields):
        status, reason, value = 'conflicting', 'source_disagreement', None
    if spec.residual and status == 'answered':
        status, reason, value = 'unknown', 'unresolved_clause', None
    return dict(question=asdict(spec), status=status, value=value, bindings=bindings,
                reason_code=reason, missing_fields=missing, unresolved_clause=spec.residual)


def bind_for_review(resolution, sources):
    _, registry = source_spans(sources)
    hashes = {row['id']: row.get('sha256') or hashlib.sha256(row['content'].encode()).hexdigest() for row in sources}
    visible = []
    for row in resolution['bindings']:
        if 'source_id' in row:
            ref = next((k for k, v in registry.items() if hashes.get(row['source_id']) == row['source_version_hash']
                        and v['source_id'] == row['source_id']
                        and row['locator'] in v['quote']), None)
            if not ref:
                return {**resolution, 'status': 'unknown', 'value': None, 'bindings': [],
                        'reason_code': 'evidence_not_visible'}
            row = {**row, 'quote_id': ref}
        visible.append(row)
    return {**resolution, 'bindings': visible}
