"""Packet references cannot mint evidence or bypass the original gates."""
import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
from sovereign_hall.run_discussion import execute_durable_committee_stage
from sovereign_hall.services.committee_meeting_store import CommitteeMeetingStore
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.model_collaboration import (
    CollaborationState, CollaborativeLLM, parse_span_review, review_committee_decision,
    REVIEW_PROMPT_VERSION,
)
from sovereign_hall.services.review_citations import source_spans


SOURCES = [{"id": "filing", "title": "原始披露", "url": "https://example.org/a",
            "publish_time": "2026-11-16", "excerpt_start": 40,
            "content": "".join(f"第{i}项营收数据原文，连续文本与数字100、200不可改写。\n" for i in range(30))}]
PROPOSAL = {"ticker": "600000", "target_position": 0.1}
DECISION = {"vote_quorum_met": True, "direction": "hold", "risk_flags": []}


def wire(**updates):
    _, refs = source_spans(SOURCES)
    return {"action": "approve", "direction": "long", "confidence": 0.7,
            "position": 0.1, "key_evidence": ["营收披露", "风险已复核"],
            "risk_flags": [], "invalid_if": "披露更正则退出", "questions": [],
            "citation_ids": list(refs)[:2], **updates}


def test_packet_preserves_all_text_metadata_and_does_not_mutate_sources():
    original = copy.deepcopy(SOURCES)
    packet, refs = source_spans(SOURCES)
    assert SOURCES == original
    assert "".join(s["text"] for s in packet[0]["content_spans"]) == SOURCES[0]["content"]
    assert {k: packet[0][k] for k in original[0] if k != "content"} == {
        k: v for k, v in original[0].items() if k != "content"}
    assert refs == source_spans(SOURCES)[1]
    assert max(len(s["quote"]) for s in refs.values()) <= 320


@pytest.mark.parametrize("change", ["body", "identity"])
def test_changed_packet_rejects_stale_quote_identifiers(change):
    modified = copy.deepcopy(SOURCES)
    modified[0]["content" if change == "body" else "id"] += "更正"
    parsed = parse_span_review(json.dumps(wire()), modified)
    assert parsed["error"] == "unknown_quote_id"


@pytest.mark.parametrize("updates,error", [
    ({"citation_ids": ["invented"]}, "unknown_quote_id"),
    ({"citation_ids": "q_000"}, "invalid_citation_ids"),
    ({"citation_ids": [False]}, "invalid_citation_ids"),
    ({"citation_ids": ["invented"] * 9}, "invalid_citation_ids"),
    ({"citations": []}, "unexpected_generated_citations"),
    ({"citation_resolution": {}}, "unexpected_generated_citations"),
    ({"position": True}, "invalid_position"),
    ({"confidence": float("nan")}, "invalid_confidence"),
    ({"questions": [""]}, "invalid_questions"),
    ({"action": "request_evidence", "direction": "hold", "position": 0,
      "questions": ["a", "b", "c", "d"]}, "missing_bounded_questions"),
    ({"risk_flags": ["账户净值低于-10%禁止买入"]}, "unconfigured_execution_gate"),
])
def test_original_schema_and_policy_checks_remain_mandatory(updates, error):
    assert parse_span_review(json.dumps(wire(**updates)), SOURCES)["error"] == error


def test_quotes_and_evidence_still_need_two_distinct_matches_for_approval():
    ref = next(iter(source_spans(SOURCES)[1]))
    assert parse_span_review(json.dumps(wire(citation_ids=[ref, ref])), SOURCES)["error"] == "insufficient_quoted_evidence"
    assert parse_span_review(json.dumps(wire(key_evidence=["仅一条"])), SOURCES)["error"] == "insufficient_quoted_evidence"


@pytest.mark.parametrize("prefix,suffix", [
    ("[committee_task_absent]\n", ""), ("<think>", "</think>"),
    ("Analysis\n```json\n", "\n```"), ("", "\n{}"),
])
def test_reasoning_incomplete_or_multiple_objects_are_not_final(prefix, suffix):
    assert not parse_span_review(prefix + json.dumps(wire()) + suffix, SOURCES)["schema_valid"]


def test_leaked_kimi_response_channel_selects_only_the_final_answer():
    channel = "<|close|>think<|sep|><|open|>response<|sep|>"
    think = 'Draft {"action":"reject"} then decide.'
    assert parse_span_review(think + channel + json.dumps(wire()), SOURCES)["schema_valid"]
    assert not parse_span_review(think + channel + "prose " + json.dumps(wire()), SOURCES)["schema_valid"]
    assert not parse_span_review(think + json.dumps(wire()), SOURCES)["schema_valid"]
    absent = "[committee_task_absent] reason=structured_output_incomplete\n" + think + channel
    assert not parse_span_review(absent + json.dumps(wire()), SOURCES)["schema_valid"]


def test_duplicate_fields_and_duplicate_source_ids_fail_closed():
    assert parse_span_review('{"citation_ids":[],"citation_ids":[]}', SOURCES)["error"] == "duplicate_field"
    assert parse_span_review(json.dumps(wire()), SOURCES * 2)["error"] == "ambiguous_source_id"


@pytest.mark.asyncio
async def test_named_dated_source_reaches_review_ahead_of_incidental_ticker_mentions(tmp_path):
    llm = await setup_review(tmp_path, [])
    docs = [{"id": str(i), "title": f"600000其他资料{i}", "content": "600000无关段落"}
            for i in range(12)]
    target = {"id": "decisive", "title": "行业盈利动能减弱与估值报告", "content": "本期利润增速下降。"}
    llm.remember_sources(docs + [target], "new-round")
    packet = llm.source_packet({"ticker": "600000", "evidence": [target["title"] + "：需要核验"]}, "new-round")
    assert packet[0]["id"] == "decisive" and len(packet) <= 8
    assert packet[0]["content"] == target["content"]
    # Exact titles rank references; a guessed or merely related title does not.
    unrelated = llm.source_packet({"ticker": "600000", "evidence": ["另一篇盈利动能减弱报告"]}, "new-round")
    assert "decisive" not in {s["id"] for s in unrelated}


async def setup_review(tmp_path, responses, round_limit=1):
    state = CollaborationState(tmp_path / "calls.json", daily_limit=4, round_limit=round_limit)
    model = SimpleNamespace(model="kimi-k3.1-pro", provider="openai", profile="kimi-k3.1-pro",
                            base_url="https://offline.invalid", chat=AsyncMock(side_effect=responses))
    llm = CollaborativeLLM(SimpleNamespace(model="research"), model,
                           settings={"review_timeout_seconds": 1}, state=state)
    llm.remember_sources(SOURCES, "round")
    return llm


@pytest.mark.asyncio
async def test_native_wire_persists_raw_and_resolved_evidence_and_resumes_once(tmp_path):
    llm = await setup_review(tmp_path, [json.dumps(wire())])
    db = DatabaseService(str(tmp_path / "private.db"))
    await db._init_db()
    try:
        scope = await ResearchRoundCoordinator(db).start(base_topic="test", research_objective="wire")
        store = CommitteeMeetingStore(db)
        meeting = await store.start_or_resume(round_id=scope.id, proposal=PROPOSAL, review_depth="full")
        results = []
        for _ in range(2):
            result, audit, _turns = await review_committee_decision(llm, PROPOSAL, DECISION,
                "反方意见保留", round_id="round", execute_stage=execute_durable_committee_stage,
                meeting_store=store, meeting_id=meeting)
            results.append(result)
        assert results[0] == results[1]
        assert result["direction"] == "long" and result["vote_quorum_met"]
        assert result["final_review"]["citation_resolution"]["references"]
        for cite in result["final_review"]["citations"]:
            assert cite["quote"] in SOURCES[0]["content"]
        assert audit[0]["prompt_version"] == REVIEW_PROMPT_VERSION
        assert audit[0]["checkpoint_resumed_count"] == 1
        assert llm.reviewer.client_impl.chat.await_count == 1
        packet = json.loads(llm.reviewer.client_impl.chat.call_args.kwargs["user"])
        assert "".join(s["text"] for s in packet["sources"][0]["content_spans"]) == SOURCES[0]["content"]
    finally:
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("quorum,response", [
    (False, None), (True, "[committee_task_absent]"),
    (True, json.dumps(wire(citation_ids=["invented"]))),
])
async def test_reference_protocol_never_fills_missing_participation_or_retries_invalid_output(tmp_path, quorum, response):
    llm = await setup_review(tmp_path, [response if response is not None else json.dumps(wire())])
    result, audits, _ = await review_committee_decision(llm, PROPOSAL,
        {**DECISION, "vote_quorum_met": quorum}, "意见", round_id="round",
        execute_stage=execute_durable_committee_stage)
    assert result["direction"] == "hold" and result["target_position"] == 0
    assert not result["vote_quorum_met"]
    assert len(audits) == 1
    assert llm.reviewer.client_impl.chat.await_count == int(quorum)
    assert audits[0]["task_count"] == int(quorum)


@pytest.mark.asyncio
async def test_supplement_recheck_keeps_original_packet_and_resumes_both_tasks(tmp_path):
    request = wire(action="request_evidence", direction="hold", position=0,
                   questions=["核对新增现金流原文"], citation_ids=[])
    new_source = {"id": "cashflow", "content": "现金流原文已经披露并可核对。"}
    seen = []
    async def respond(**kwargs):
        packet = json.loads(kwargs["user"])
        seen.append(packet)
        return json.dumps(request)
    llm = await setup_review(tmp_path, respond, round_limit=2)
    supplement = AsyncMock(return_value={"sources": [new_source]})
    db = DatabaseService(str(tmp_path / "private.db"))
    await db._init_db()
    try:
        scope = await ResearchRoundCoordinator(db).start(base_topic="test", research_objective="recheck")
        store = CommitteeMeetingStore(db)
        meeting = await store.start_or_resume(round_id=scope.id, proposal=PROPOSAL, review_depth="full")
        for _ in range(2):
            result, audits, _ = await review_committee_decision(llm, PROPOSAL, DECISION,
                "意见", round_id="round", execute_stage=execute_durable_committee_stage,
                meeting_store=store, meeting_id=meeting, supplement=supplement)
        assert result["vote_quorum_met"] and result["direction"] == "hold"
        assert len(audits) == 2 and all(a["checkpoint_resumed_count"] == 1 for a in audits)
        assert llm.reviewer.client_impl.chat.await_count == 2
        assert [s["id"] for s in seen[0]["sources"]] == ["filing"]
        assert [s["id"] for s in seen[1]["sources"]] == ["cashflow", "filing"]
        assert "".join(s["text"] for s in seen[0]["sources"][0]["content_spans"]) == SOURCES[0]["content"]
    finally:
        await db.close()
