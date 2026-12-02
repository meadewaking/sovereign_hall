"""Keep action-conditioned feedback faithful at the research-memory boundary."""
import json

import pytest

from sovereign_hall.services.prediction_feedback import (
    format_prediction_feedback, prediction_feedback,
)
from sovereign_hall.services.learning_engine import LearningEngine
from sovereign_hall.services.research_memory import retrieve_memory
from sovereign_hall.services.compressed_json import pack_text
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.storage_archive import content_hash


def observation(**changes):
    return dict(id="hold-missed", round_id="source-round", ticker="300026", direction="hold",
                status="validated", result="wrong", current_price=3.18,
                actual_hit_price=3.339, actual_return=.05, actual_hit_type="missed_upside",
                actual_hit_date="2026-10-12", predicted_at="2026-09-27T08:27:47",
                validated_at="2026-10-27T08:33:26", **changes)


def changed(**changes):
    return {**observation(), **changes}


def test_real_hold_missed_upside_is_not_a_failed_bullish_thesis_or_account_loss():
    row = observation()
    original = dict(row)
    card = prediction_feedback(row, as_of="2026-10-27T09:00:00+08:00")
    assert card["outcome"] == "missed_upside"
    assert card["underlying_price_return"] == .05
    assert card["thesis_verdict"] == "not_evaluated"
    assert card["realized_net_account_return"] is None
    assert "错失" in card["interpretation"] and "不是账户净收益" in format_prediction_feedback(row)
    assert row == original


@pytest.mark.parametrize("direction,result,hit,change", [
    ("hold", "correct", "avoided_downside", -.05),
    ("watch", "correct", "neutral_band_held", 0),
    ("neutral", "partial", "neutral_band_both_sides", .01),
    ("long", "wrong", "stop_loss", -.05),
    ("short", "correct", "target", -.05),
])
def test_other_price_path_types_preserve_action_and_underlying_price_sign(direction, result, hit, change):
    card = prediction_feedback(changed(direction=direction, result=result, actual_hit_type=hit,
        actual_return=change, actual_hit_price=3.18 * (1 + change)))
    assert card["outcome"] == hit
    assert card["underlying_price_return"] == change
    assert card["realized_net_account_return"] is None


@pytest.mark.parametrize("changes", [
    {"result": "correct"}, {"actual_return": -.05}, {"actual_hit_price": 1.0},
    {"direction": "long"},
])
def test_conflicting_fields_cannot_become_a_settled_outcome(changes):
    card = prediction_feedback(changed(**changes))
    assert card["outcome"] in {"inconsistent_record", "legacy_outcome_only"}
    assert card["underlying_price_return"] is None


def test_unknown_legacy_result_never_infers_missed_upside_from_wrong_alone():
    card = prediction_feedback(changed(actual_hit_type=None))
    assert card["outcome"] == "legacy_outcome_only"
    assert card["underlying_price_return"] is None


@pytest.mark.parametrize("changes,cutoff", [
    ({"status": "pending", "result": "unknown"}, "2026-10-28T09:00:00+08:00"),
    ({}, "2026-10-27T08:00:00+08:00"),
    ({}, "invalid-cutoff"),
])
def test_pending_future_or_invalid_cutoff_cannot_publish_observed_price_return(changes, cutoff):
    card = prediction_feedback(changed(**changes), as_of=cutoff)
    assert card["outcome"] == "unresolved"
    assert card["underlying_price_return"] is None


async def test_outcome_cards_survive_narrative_budget_and_archived_availability(tmp_path):
    db = DatabaseService(str(tmp_path / "memory.db"))
    await db._init_db()
    try:
        prediction = observation()
        memory = dict(schema_version=1, round_id="source-round", topic="中药配方颗粒集采",
            completed_at="2026-09-27T08:28:10", status="completed", failure_reason=None,
            conclusions=[dict(id=1, conclusion="历史声称HOLD/wrong证明看多逻辑错误。" * 300)],
            reflections=[], predictions=[prediction], decisions=[], evidence=[])
        await db._connection.execute("INSERT INTO research_memories VALUES (?,?,?,?,?,?,?)",
            (memory["round_id"], content_hash(memory), memory["topic"], "2026-10-27T01:00:00+00:00",
             memory["completed_at"], memory["status"], json.dumps(memory, ensure_ascii=False)))
        await db._connection.commit()
        prompt = await retrieve_memory(db.db_path, memory["topic"], as_of="2026-10-27T10:00:00+08:00", max_chars=700)
        assert len(prompt) <= 700
        assert "missed_upside" in prompt and "+5.00%" in prompt
        assert "source-round" in prompt
        assert "历史声称" not in prompt
        assert await retrieve_memory(db.db_path, memory["topic"], as_of="2026-10-27T08:30:00+08:00") == ""
    finally:
        await db.close()


async def test_research_memory_reconciles_only_execution_events_visible_at_the_cutoff(tmp_path):
    from sovereign_hall.application.run_research_round import ResearchRoundCoordinator

    db = DatabaseService(str(tmp_path / "memory.db"))
    await db._init_db()
    try:
        topic = "执行结果回读"
        coordinator = ResearchRoundCoordinator(db)
        round_ = await coordinator.start(base_topic=topic, research_objective=topic)
        before = "2026-11-27T09:30:47.218048+08:00"
        after = "2026-11-27T09:30:47.218049+08:00"
        prediction = dict(id="entry", ticker="002415", direction="long", status="awaiting_entry_quote",
                          result="unknown", predicted_at="2026-11-26T19:50:00")
        unquoted = dict(prediction, id="no-quote", ticker="600183")
        memory = dict(schema_version=1, round_id=round_.id, topic=topic,
                      completed_at="2026-11-26T19:51:35", status="completed",
                      terminal_code="market_closed_pending",
                      failure_reason="模拟投资管线已持久化明确终态；fills=0",
                      conclusions=[], reflections=[], predictions=[prediction, unquoted],
                      decisions=[], evidence=[], event_ids=[])
        conn = await db._get_connection()
        await conn.execute("INSERT INTO research_memories VALUES (?,?,?,?,?,?,?)",
                           (round_.id, content_hash(memory), topic, "2026-11-26T11:52:00+00:00",
                            memory["completed_at"], "completed", json.dumps(memory, ensure_ascii=False)))
        events = [
            ("PredictionQuoteAnchored", {"ticker": "002415", "prediction_id": "entry"}),
            ("SimulatedFillCreated", {"ticker": "002415", "trade_id": 89, "direction": "buy",
                                     "shares": 100, "total_fee": 6.657}),
            ("ExecutionRejectedWithoutQuote", {"ticker": "600183", "prediction_id": "no-quote",
                                               "intent_id": "rejected-intent", "blocker_code": "quote_unavailable"}),
            ("ExecutionRejectedWithQuote", {"ticker": "600000", "intent_id": "later-intent",
                                            "blocker_code": "lot_size_cap_infeasible"}),
        ]
        for sequence, (kind, payload) in enumerate(events, 2):
            recorded_at = ("2026-11-27T01:30:47.218050Z" if sequence == 5 else
                           "2026-11-27T09:30:47.218049")
            await conn.execute("""INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at)
                                  VALUES (?,?,?,?,?)""",
                               (round_.id, sequence, kind, json.dumps(payload), recorded_at))
        await conn.commit()

        reader = LearningEngine(db.db_path)
        prior = await reader.generate_research_memory_prompt(topic, as_of=before)
        observed = await reader.generate_research_memory_prompt(topic, as_of=after)
        assert "存档终态=market_closed_pending" in prior
        assert "002415 long | 状态=awaiting_entry_quote" in prior
        assert "模拟成交[89]" not in prior and "rejected-intent" not in prior
        assert "模拟成交[89] | buy 100股 | 费用=6.657元" in observed
        assert "002415 long | 状态=pending 结果=unknown" in observed
        assert "600183 long | 状态=execution_rejected 结果=unknown" in observed
        assert "执行拒绝[rejected-intent] | 阻断=quote_unavailable" in observed
        assert "later-intent" not in observed and "fills=0" not in observed
        assert await reader.generate_research_memory_prompt(topic, as_of=after) == observed
        async with conn.execute("SELECT memory_json FROM research_memories WHERE round_id=?", (round_.id,)) as cursor:
            assert json.loads((await cursor.fetchone())[0]) == memory

        # A newer episode may be published after the event was already written.
        async with conn.execute("SELECT id FROM round_events WHERE round_id=?", (round_.id,)) as cursor:
            event_ids = [row[0] for row in await cursor.fetchall()]
        newer = dict(memory, event_ids=event_ids)
        await conn.execute("INSERT INTO research_memories VALUES (?,?,?,?,?,?,?)",
                           (round_.id, content_hash(newer), topic, "2026-11-27T01:35:00+00:00",
                            newer["completed_at"], "completed", json.dumps(newer, ensure_ascii=False)))
        await conn.commit()
        archived = await reader.generate_research_memory_prompt(topic, as_of="2026-11-27T09:35:00+08:00")
        assert archived.count("模拟成交[89]") == 1
        assert archived.count("执行拒绝[rejected-intent]") == 1
        assert await reader.generate_research_memory_prompt(topic, as_of=after) == observed
    finally:
        await db.close()


async def test_exact_topic_reads_recent_execution_without_published_episodes(tmp_path):
    from sovereign_hall.application.run_research_round import ResearchRoundCoordinator

    db = DatabaseService(str(tmp_path / "memory.db"))
    await db._init_db()
    try:
        topic = "执行回执优先"
        coordinator = ResearchRoundCoordinator(db)
        own = await coordinator.start(base_topic=topic, research_objective=topic)
        other = await coordinator.start(base_topic="无关议题", research_objective="无关议题")
        refusal = dict(ticker="600001", intent_id="lot-rejection", blocker_code="lot_size_cap_infeasible",
                       price=12.25, quote_snapshot_id="quote-refusal", reason="一手市值1225元。" * 8)
        packed = pack_text(json.dumps(refusal, ensure_ascii=False))
        assert packed is not None
        fill = dict(ticker="002415", trade_id=89, direction="buy", shares=100, total_fee=6.657, price=33.14)
        events = [
            (own.id, 2, "SimulatedFillCreated", json.dumps(fill | {"trade_id": 1}), "2026-11-12T09:31:00"),
            (own.id, 3, "SimulatedFillCreated", json.dumps(fill), "2026-11-27T09:30:47.218049"),
            (own.id, 4, "ExecutionRejectedWithQuote", packed, "2026-11-27T09:31:00"),
            (other.id, 2, "SimulatedFillCreated", json.dumps(fill | {"trade_id": 27}), "2026-11-27T09:30:56"),
        ]
        conn = await db._get_connection()
        await conn.executemany("INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) VALUES (?,?,?,?,?)", events)
        await conn.commit()

        reader = LearningEngine(db.db_path)
        before = await reader.generate_research_memory_prompt(topic, as_of="2026-11-27T01:30:47.218048Z")
        assert before == ""
        observed = await reader.generate_research_memory_prompt(topic, as_of="2026-11-27T01:31:00Z")
        assert "模拟成交[89] | buy 100股 | 费用=6.657元 | 成交价=33.14元" in observed
        assert "执行拒绝[lot-rejection] | 阻断=lot_size_cap_infeasible | 检查价=12.25元" in observed
        assert "行情快照=quote-refusal" in observed and "一手市值1225元" in observed
        assert own.id in observed and other.id not in observed
        assert "模拟成交[1]" not in observed
        assert await retrieve_memory(db.db_path, topic, as_of="2026-11-27T01:31:00Z", limit=0) == ""
    finally:
        await db.close()


async def test_global_lessons_distinguish_missed_opportunities_and_do_not_command_smaller_hold(tmp_path):
    from sovereign_hall.services.decision_tracker import ensure_prediction_tables
    path = str(tmp_path / "predictions.db")
    await ensure_prediction_tables(path)
    import sqlite3
    row = observation()
    row.update(confidence=.6, expected_days=30, discussion_context="原看多提案改为观望")
    with sqlite3.connect(path) as conn:
        fields = list(row)
        conn.execute(f"INSERT INTO price_predictions({','.join(fields)}) VALUES ({','.join('?' for _ in fields)})",
                     tuple(row.values()))
    prompt = await LearningEngine(path).generate_lessons_prompt()
    assert "missed_upside" in prompt and "错失上涨" in prompt
    assert "必须降低仓位" not in prompt
    assert "not_evaluated" not in prompt  # The user-facing form uses plain Chinese.
