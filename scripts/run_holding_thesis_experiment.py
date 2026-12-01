"""Run one frozen, nonexecuting holding thesis diagnostic; never resample an arm.

Prepare input.json/protocol.json/runtime first. The control is the live pure
protective holding policy, not the entry committee that rejects held tickers.
"""
import asyncio
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys
import time


async def main(run):
    sys.dont_write_bytecode = True
    protocol = json.loads((run/'protocol.json').read_bytes())
    sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    if sha(run/'input.json') != protocol['input_sha256'] or sha(Path(__file__)) != protocol['worker_sha256']:
        raise RuntimeError('frozen input/worker changed')
    for rel, expected in protocol['code_sha256'].items():
        if sha(run/'runtime/sovereign_hall'/rel) != expected:
            raise RuntimeError('frozen source changed: '+rel)
    sys.path.insert(0, str(run/'runtime'))
    from sovereign_hall.services.experiment_runtime import isolate_process, RecordedLLM, write_json
    isolate_process(run/'candidate')
    from sovereign_hall.core.config import get_config
    from sovereign_hall.services.holding_thesis_review import build_packet, run_review, VERSION
    from sovereign_hall.services.llm_client import LLMClient
    data = json.loads((run/'input.json').read_bytes())
    if get_config().get('simulation') != data['state']['policy']:
        raise RuntimeError('effective simulation policy drift')
    packet = build_packet(data)
    write_json(Path.cwd()/'packet.json',packet)
    write_json(Path.cwd()/'control.json',dict(version='live_protective_holding_policy',
        input_sha256=packet['input_sha256'], review=packet['protective_review'],
        historical_prediction=False, executable=False))
    settings = get_config().get('model_collaboration')
    clients, ledgers = {}, {}
    for role, profile in [('research',settings['research_profile']),('review',settings['review_profile'])]:
        clients[role] = LLMClient(profile=profile, max_retries=0, timeout=180)
        directory = Path.cwd()/role
        directory.mkdir()
        ledgers[role] = RecordedLLM(clients[role],directory,max_calls=1)
    events=[]
    async def record(role,payload):
        events.append(dict(role=role,payload=payload))
        write_json(Path.cwd()/'events.json',events)
    start=time.monotonic()
    result=dict(version=VERSION,status='started',input_sha256=packet['input_sha256'],
        experiment_id=protocol['experiment_id'], original_event_id=packet['event_id'],
        execution_intents=0,fills=0,predictions_written=0,production_writes=0,
        return_window_started=False,return_improvement=None)
    try:
        result['decision']=await asyncio.wait_for(run_review(ledgers['research'],ledgers['review'],
            packet,record=record),protocol['budget']['wall_seconds'])
        result['status']='completed'
    except BaseException as exc:
        result.update(status='failed',error_type=type(exc).__name__,error=str(exc)[:700])
        if isinstance(exc,asyncio.CancelledError):
            raise
    finally:
        for client in clients.values():
            await client.close()
        result.update(finished_at=datetime.now().astimezone().isoformat(),
            elapsed_seconds=time.monotonic()-start,
            accounting={role:ledger.summary() for role,ledger in ledgers.items()})
        write_json(Path.cwd()/'result.json',result)
        print(json.dumps({k:result[k] for k in ('status','elapsed_seconds')},ensure_ascii=False))


if __name__=='__main__':
    asyncio.run(main(Path(sys.argv[1]).resolve()))
