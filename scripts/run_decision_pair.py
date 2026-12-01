"""Compare the real committee with one researcher using private subprocesses."""
import argparse
import asyncio
from datetime import datetime
from pathlib import Path
import sys
from time import monotonic

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))
from sovereign_hall.services.research_pair_store import load, seal
from sovereign_hall.services.etf_evidence_contract import digest


async def decide(raw, arm, out):
    from sovereign_hall.core.config import get_config
    from sovereign_hall.services.model_collaboration import create_llm_client
    from sovereign_hall.services.decision_comparison import CommitteeProducer, SingleResearcherProducer, freeze_input, preflight
    packet = freeze_input(**raw)
    config = get_config()
    config.set('simulation', packet['policy'])
    config.set('model_collaboration.state_path', str(out / 'budget.json'))
    config.set('model_collaboration.etf_evidence_capture_dir', None)
    config.set('model_collaboration.decision_comparison_capture_dir', None)
    config.set('model_collaboration.etf_evidence_mode', 'legacy')
    llm = create_llm_client()
    started = monotonic()
    try:
        producer = CommitteeProducer(llm) if arm == 'committee' else SingleResearcherProducer(llm.reviewer.for_round(packet['input_hash']))
        decision = await producer.decide(packet)
        actions, rejections = preflight(decision, packet)
        return dict(status='completed', input_hash=packet['input_hash'], decision=decision, actions=actions,
                    rejections=rejections, usage=llm.get_stats(), elapsed_seconds=monotonic()-started,
                    completed_at=datetime.now().astimezone().isoformat())
    finally:
        await llm.close()


async def invoke(raw, arm, directory, timeout=900):
    directory.mkdir(parents=True, exist_ok=True)
    frozen = directory / 'input.json'; seal(frozen, raw)
    work = directory / 'worker'
    result = work / 'result.json'
    if result.exists():
        return load(result)
    if work.exists():
        return {'status': 'failed', 'error': 'interrupted_arm'}
    process = await asyncio.create_subprocess_exec(sys.executable, str(Path(__file__).resolve()), '_worker',
        str(frozen.resolve()), arm, str(work.resolve()))
    try:
        await asyncio.wait_for(process.wait(), timeout)
    finally:
        if process.returncode is None:
            process.kill(); await process.wait()
    return load(result) if result.exists() else {'status': 'failed', 'error': 'worker_failed'}


async def compare(raw, out):
    async def safe(arm):
        try:
            return await invoke(raw, arm, out / arm)
        except Exception as exc:
            return {'status': 'failed', 'error': type(exc).__name__}
    committee, single = await asyncio.gather(safe('committee'), safe('single'))
    comparable = all(r['status'] == 'completed' for r in (committee, single))
    differences = [k for k in ('direction', 'target_position', 'invalid_if') if comparable and
                   committee['decision'].get(k) != single['decision'].get(k)]
    summary = dict(input_hash=digest(raw), committee=committee, single=single, comparable=comparable,
                   differences=differences, promotion_eligible=False)
    seal(out / 'comparison.json', summary)
    return summary


def main():
    if sys.argv[1:2] == ['_worker']:
        _, _, src, arm, dest = sys.argv
        raw = load(src); out = Path(dest)
        from sovereign_hall.services.experiment_runtime import isolate_process
        isolate_process(out)
        try:
            result = asyncio.run(decide(raw, arm, out))
        except Exception as exc:
            result = dict(status='failed', error=type(exc).__name__, reason=str(exc)[:240])
        seal(out / 'result.json', result); return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True); parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    result = asyncio.run(compare(load(args.input), args.out.resolve()))
    print({k: result[k] for k in ('comparable', 'differences')})


if __name__ == '__main__':
    main()
