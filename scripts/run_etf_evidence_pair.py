"""Register, run, replay or score the private ETF question experiment."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import fcntl
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))
from sovereign_hall.services.etf_evidence_contract import digest, instant
from sovereign_hall.services.research_pair_store import blind_case, load, read_case, score, seal


async def register(directory, design):
    from sovereign_hall.services.policy_snapshot_service import PolicyManifest, PolicySnapshotService, runtime_code_artifacts
    from sovereign_hall.services.experiment_registry_service import ExperimentRegistryService
    from sovereign_hall.domain.portfolio.shadow import ExecutionClock
    artifacts = runtime_code_artifacts(ROOT, 'scripts/run_etf_evidence_pair.py')
    seal(directory / 'artifacts.json', artifacts)
    from sovereign_hall.core.config import get_config
    config = get_config()
    # Freeze actual deployment names and prices but never serialize credentials.
    settings = config.get('model_collaboration')
    profiles = {role: {k: config.get_llm_config(settings[role + '_profile']).get(k)
                       for k in ('model', 'provider', 'base_url', 'structured_output_reasoning_effort')}
                for role in ('research', 'review')}
    seal(directory / 'models.json', {'profiles': profiles, 'pricing': config.get('pricing')})
    ids = []
    db = directory / 'registry.db'
    for arm in ('control', 'candidate'):
        snap = await PolicySnapshotService(db).register(PolicyManifest('etf_question_pair', arm + digest(design)[:16],
            code_artifacts=artifacts, effective_config={'arm': arm, 'design': design}, changes_behavior=True,
            change_reason='Compare original and question-directed ETF supplementation'))
        ids.append(snap.snapshot_id)
    registry = ExperimentRegistryService(db)
    key = 'etf_question_' + digest(design)[:20]
    if not await registry.get(key):
        await registry.register(experiment_id=key, hypothesis='Correctly resolve more original questions at fixed budget',
            control_policy_snapshot_id=ids[0], candidate_policy_snapshot_id=ids[1], decision_node_changed='supplement only',
            information_cutoff_rule='frozen first request; dated public sources only', observation_start=design['start'],
            benchmark_definition='native supplement', execution_clock=ExecutionClock.PRODUCTION_EQUIVALENT_FORWARD,
            universe_policy='consecutive natural ETF requests', fee_version='nonexecuting', instrument_rule_version='ETF',
            primary_metric='paired correct answers', failure_rule='include failed arms', minimum_samples=20,
            review_schedule='20 cases or 20 exchange sessions', rollback_rule='disable private runner')


def worker(case_path, arm, out, limits, replay=None):
    case = read_case(case_path)['case']
    from sovereign_hall.services.experiment_runtime import isolate_process
    isolate_process(out)
    if replay:
        def offline(event, args):
            if event.startswith('socket.') and event != 'socket.__new__':
                raise RuntimeError('offline replay denied network access')
        sys.addaudithook(offline)
    from sovereign_hall.services.evidence_pair_worker import run_arm
    try:
        result = asyncio.run(run_arm(case, arm, out, limits, replay))
    except Exception as exc:
        result = {'status': 'failed', 'error': type(exc).__name__, 'reason': str(exc)[:200]}
    seal(out / 'result.json', result)


def launch(case, arm, out, limits, replay=None):
    if not out.exists():
        cmd = [sys.executable, str(Path(__file__).resolve()), '_worker', str(case), arm, str(out), json.dumps(limits)]
        if replay:
            cmd.append(str(replay))
        try:
            subprocess.run(cmd, check=True, timeout=limits['seconds'] + 40)
        except (subprocess.SubprocessError, OSError) as exc:
            out.mkdir(exist_ok=True, parents=True)
            if not (out / 'result.json').exists():
                seal(out / 'result.json', {'status': 'failed', 'error': type(exc).__name__})
    if not (out / 'result.json').exists():
        seal(out / 'result.json', {'status': 'failed', 'error': 'interrupted_arm'})
    return load(out / 'result.json')


def collect(design, directory):
    from sovereign_hall.services.exchange_calendar import load_exchange_calendar
    from sovereign_hall.services.model_collaboration import parse_review, parse_span_review
    from sovereign_hall.domain.portfolio.instruments import is_etf_ticker
    start = instant(design['start'])
    sessions = sorted(day for day, opened in load_exchange_calendar(start.year).sessions.items()
                      if opened and day >= start.date().isoformat())
    if len(sessions) < 20:
        sessions += sorted(day for day, opened in load_exchange_calendar(start.year + 1).sessions.items() if opened)
    cases = sorted((read_case(p) for p in Path(design['spool']).glob('*.json')),
                   key=lambda e: (instant(e['case']['captured_at']), e['case_id']))
    packets, seen = [], set()
    for env in cases:
        c, key = env['case'], env['case_id']
        p = c['packet']; ticker = p['proposal']['ticker']
        if not is_etf_ticker(ticker) or instant(c['captured_at']) < start or c['captured_at'][:10] > sessions[19]:
            continue
        wire = c['settings'].get('review_citation_wire', True)
        sources = [{**r, 'content': ''.join(span['text'] for span in r['content_spans'])} for r in p['sources']] if wire else p['sources']
        parsed = (parse_span_review if wire else parse_review)(c['first_review_raw'], sources)
        if not parsed.get('schema_valid') or parsed['action'] != 'request_evidence':
            raise ValueError('capture is not an original request')
        question = parsed['questions'][0]  # prespecified; hidden from the arm planner
        event = (ticker, p['proposal'].get('event_id') or digest(question.strip()))
        if event in seen:
            continue
        seen.add(event)
        path = directory / key / 'manifest.json'
        seal(path, env)
        seal(path.parent / 'rubric.json', {'question': question, 'criterion': design['rubric']})
        limits = design['limits']
        if (datetime.now().astimezone() - instant(c['captured_at'])).total_seconds() > limits['seconds']:
            results = {}
            for arm in ('control', 'candidate'):
                saved = path.parent / arm / 'result.json'
                if not saved.exists():
                    seal(saved, {'status': 'failed', 'error': 'missed_observation_window'})
                results[arm] = load(saved)
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = {arm: pool.submit(launch, path, arm, path.parent / arm, limits) for arm in ('control', 'candidate')}
                results = {arm: job.result() for arm, job in jobs.items()}
        packets.append(blind_case(directory, key, results, question))
        if len(packets) == 20:
            break
    return packets


def main():
    if sys.argv[1:2] == ['_worker']:
        _, _, case, arm, out, limits, *replay = sys.argv
        return worker(Path(case), arm, Path(out), json.loads(limits), Path(replay[0]) if replay else None)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='cmd', required=True)
    run = commands.add_parser('run'); run.add_argument('--design', type=Path, required=True); run.add_argument('--out', type=Path, required=True)
    replay = commands.add_parser('replay'); replay.add_argument('--manifest', type=Path, required=True); replay.add_argument('--offline', action='store_true', required=True)
    scoring = commands.add_parser('score'); scoring.add_argument('--run', type=Path, required=True); scoring.add_argument('--labels', type=Path, required=True)
    args = parser.parse_args()
    if args.cmd == 'replay':
        path = args.manifest.resolve(); limits = load(path.parents[1] / 'design.json')['limits']
        with tempfile.TemporaryDirectory() as tmp:
            for arm in ('control', 'candidate'):
                original = path.parent / arm
                replayed = launch(path, arm, Path(tmp) / arm, limits, original)
                saved = load(original / 'result.json')
                if saved['status'] != 'completed':
                    raise ValueError(f'{arm}: incomplete receipt, cannot certify replay')
                for field in ('status', 'final_review', 'answer', 'questions'):
                    if replayed.get(field) != saved.get(field):
                        raise ValueError(f'replay differs: {arm}/{field}')
        print('offline replay verified'); return
    if args.cmd == 'score':
        packets = [json.loads(s) for s in (args.run / 'blind_packets.jsonl').read_text().splitlines()]
        result = score(args.run, packets, [json.loads(s) for s in args.labels.read_text().splitlines()])
        seal(args.run / ('comparison_' + digest(packets)[:12] + '.json'), result)
        print(json.dumps(result, ensure_ascii=False)); return
    directory = args.out.resolve(); directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        design = load(args.design)
        limits = design['limits']
        for k, high in {'input_bytes': 500000, 'output_tokens': 8000, 'seconds': 600, 'http_requests': 60}.items():
            if type(limits.get(k)) is not int or not 0 < limits[k] <= high:
                raise ValueError('invalid experiment limit: ' + k)
        if type(limits.get('max_estimated_usd')) not in (float, int) or not 0 < limits['max_estimated_usd'] <= 2:
            raise ValueError('invalid per-arm estimated model cost bound')
        if not (directory / 'design.json').exists() and instant(design['start']) < datetime.now().astimezone():
            raise ValueError('register the prospective design before the observation window')
        seal(directory / 'design.json', design)
        asyncio.run(register(directory, design))
        packets = collect(design, directory)
        for name, rows in [('blind_packets', packets), ('cases', [{'case_id': p['case_id']} for p in packets])]:
            tmp = directory / (name + '.tmp'); tmp.write_text(''.join(json.dumps(p, ensure_ascii=False) + '\n' for p in rows)); tmp.replace(directory / (name + '.jsonl'))
        print(f'{len(packets)} included cases')


if __name__ == '__main__':
    main()
