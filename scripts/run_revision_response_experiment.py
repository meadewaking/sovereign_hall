"""Evaluate immutable independent captures. Never trade or call a model.

This is the feasibility stage of portfolio_action_research_20261013_v1, v5.
It refuses reused output and captures after cutoff. It does not initialize or
write any account/database, and cannot promote a strategy.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import json
from pathlib import Path
import sys


async def capture(directory: Path):
    """One new independent source slice, never a new return window.

    Freeze first-20 source selection before history/quotes. Source coverage and
    broker blocks are retained, including days with no qualifying revision.
    """
    import httpx
    from sovereign_hall.domain.portfolio.instruments import infer_market_for_code
    today = datetime.now().astimezone().date()
    if today.year != 2026:
        raise ValueError('v5 fiscal-year definition is frozen to 2026; explicit revision required')
    directory.mkdir(parents=True, exist_ok=False)
    def write(name, obj):
        with (directory/name).open('x') as f:
            f.write(json.dumps(obj, ensure_ascii=False, indent=2, allow_nan=False)+'\n')
    async with httpx.AsyncClient(timeout=25, follow_redirects=True) as client:
        async def fetch(params):
            rec = dict(params=params, requested_at=datetime.now().astimezone().isoformat())
            try:
                r = await client.get('https://reportapi.eastmoney.com/report/list', params=params)
                rec.update(url=str(r.url), status=r.status_code, captured_at=datetime.now().astimezone().isoformat(),
                           body_sha256=hashlib.sha256(r.content).hexdigest(), payload=r.json())
            except Exception as exc:
                rec.update(error_type=type(exc).__name__, error=str(exc))
            return rec
        params = dict(industryCode='*', industry='*', rating='*', ratingchange='*',
            beginTime=(today-timedelta(days=5)).isoformat(), endTime=today.isoformat(),
            pageNo=1, pageSize=100, qType=0)
        discovery = await fetch(params)
        write('discovery.json', discovery)
        rows = discovery['payload']['data']
        selected = []
        for r in rows:
            code = r['stockCode']
            if code in {v['stockCode'] for v in selected} or not code.startswith(
                    ('000','001','002','003','300','301','600','601','603','605','688')):
                continue
            try:
                market = infer_market_for_code(code).value
            except ValueError:
                continue
            selected.append({**r, 'market':market})
            if len(selected) == 20:
                break
        write('selection.json', dict(selected_at=datetime.now().astimezone().isoformat(),
            rule='first 20 distinct supported A-share issuers in discovery source order; no history/price/outcome filter',
            source_hits=discovery['payload']['hits'], captured_page=1,
            source_total_pages=discovery['payload']['TotalPage'], reports=selected,
            discovery_sha256=hashlib.sha256((directory/'discovery.json').read_bytes()).hexdigest()))
        semaphore = asyncio.Semaphore(5)
        async def history(r):
            async with semaphore:
                rec = await fetch({**params, 'code':r['stockCode'], 'beginTime':'2026-01-01'})
                write('history_'+r['stockCode']+'.json', rec)
        await asyncio.gather(*(history(r) for r in selected))
        write('acquisition_summary.json', dict(finished_at=datetime.now().astimezone().isoformat(),
            http_requests=1+len(selected), model_calls=0, main_database_writes=0,
            experiment_id='portfolio_action_research_20261013_v1', revision='revision_price_response_v5',
            return_window_started=False))


def evaluate(directory: Path, output: Path, packet_path: Path | None = None):
    from sovereign_hall.services.revision_response_policy import screen_revision, compile_plan, VERSION
    if output.exists():
        raise RuntimeError('existing result cannot be overwritten or resampled')
    selection_path = directory / 'selection.json'
    selection = json.loads(selection_path.read_bytes())
    if not selection['reports']:
        raise ValueError('no source slice; an empty capture is not a successful screening experiment')
    if hashlib.sha256((directory/'discovery.json').read_bytes()).hexdigest() != selection['discovery_sha256']:
        raise ValueError('discovery capture changed')
    receipts = {r['stockCode']:json.loads((directory / ('history_'+r['stockCode']+'.json')).read_bytes())
                for r in selection['reports']}
    packet = json.loads(packet_path.read_bytes()) if packet_path else {}
    cutoff = packet['cutoff'] if packet else max([json.loads((directory/'discovery.json').read_bytes())['captured_at'],
        *[r['captured_at'] for r in receipts.values() if 'captured_at' in r]])
    screens = [screen_revision(r, receipts[r['stockCode']], cutoff=cutoff) for r in selection['reports']]
    plans = [compile_plan(s, packet.get('evidence', {}).get(s['ticker'], {}), packet.get('state', {})) for s in screens]
    qualifying = [s for s in screens if s['action'] == 'RESEARCH']
    value = dict(experiment_id='portfolio_action_research_20261013_v1', revision=VERSION,
        measured_at=datetime.now().astimezone().isoformat(), cutoff=cutoff, screens=screens, plans=plans,
        counts=dict(Counter(s['code'] for s in screens)),
        broker_concentration=dict(Counter(r.get('orgSName') or r.get('orgCode') or 'unknown' for r in selection['reports'])),
        qualifying_positive_screens=len(qualifying),
        decision_architecture_comparison_eligible=any('economics' in p for p in plans),
        primary_authentication_and_price_capture_needed=bool(qualifying),
        control_model_run=False, candidate_model_calls=0,
        control_not_run_reason='no price-discriminating authenticated positive input; both paths would be stopped by the same evidence gate' if not qualifying else 'authenticate original pair and freeze common price/account before actual control',
        primary_reports_authenticated=2*sum(bool(p.get('original_reports_authenticated')) for p in plans), execution_intents=0, fills=0,
        production_writes=0, historical_predictions_written=0,
        return_window_started=False, investment_improvement=None, promotion_eligible=False,
        input_sha256={str(p.relative_to(directory)):hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [selection_path,directory/'discovery.json',*[directory/('history_'+r['stockCode']+'.json') for r in selection['reports']]]})
    if packet_path:
        value['common_packet_sha256'] = hashlib.sha256(packet_path.read_bytes()).hexdigest()
    with output.open('x') as f:
        f.write(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False)+'\n')
    print(json.dumps({k:value[k] for k in ['cutoff','counts','broker_concentration','qualifying_positive_screens','decision_architecture_comparison_eligible']},ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--packet', type=Path, help='authenticated primary evidence, common prices/account and later frozen cutoff')
    parser.add_argument('--capture', action='store_true', help='capture a new bounded independent slice into a new directory before screening')
    args = parser.parse_args()
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    if args.capture:
        asyncio.run(capture(args.directory.resolve()))
    evaluate(args.directory.resolve(), args.output.resolve(), args.packet.resolve() if args.packet else None)


if __name__ == '__main__':
    main()
