"""Explicit private forward observer. Run `init` before prospective input exists."""
import argparse
import asyncio
import fcntl
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))


async def main(args):
    from sovereign_hall.core.config import get_config
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.market_data import MarketDataService
    from sovereign_hall.services.research_forward import ResearchForward
    from sovereign_hall.services.research_pair_store import load, seal
    from sovereign_hall.services.policy_snapshot_service import runtime_code_artifacts
    from sovereign_hall.scripts.run_decision_pair import invoke
    directory = args.out.resolve()
    config = get_config()
    contract = {'code': runtime_code_artifacts(ROOT, 'scripts/run_decision_pair.py'),
                'settings': {k: config.get(k) for k in ('simulation', 'research', 'model_collaboration', 'pricing', 'llm_profiles')},
                'timeout': args.timeout}
    from sovereign_hall.services.policy_snapshot_service import _strip_sensitive
    contract['settings'] = _strip_sensitive(contract['settings'])
    if args.command == 'init':
        seal(directory / 'design.json', contract)
    elif contract != load(directory / 'design.json'):
        raise ValueError('private forward design drift; do not continue this window')
    db = DatabaseService(str(directory / 'registry.db'))
    await db._init_db()
    observer = ResearchForward(db, MarketDataService(), root=directory, policy=config.get('simulation'))
    try:
        await observer.initialize()
        if args.command == 'recover':
            await observer.recover()
        elif args.command == 'tick':
            await observer.tick()
        elif args.command == 'observe':
            await observer.observe(load(args.input), invoke, timeout=args.timeout)
        print(observer.experiment_id, observer.last_status.get('evaluation_status'))
    finally:
        await observer.close()
        await observer.market.close()
        await db.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['init', 'observe', 'tick', 'recover'])
    parser.add_argument('--out', required=True, type=Path); parser.add_argument('--input', type=Path)
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args()
    if args.command == 'observe' and not args.input or not 1 <= args.timeout <= 900:
        parser.error('observe needs --input; timeout must be 1..900 seconds')
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out / '.research-forward.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        asyncio.run(main(args))
