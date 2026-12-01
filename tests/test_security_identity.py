"""Identity-only fixtures; no investment evidence, historical quotes or fills."""
import base64
from datetime import datetime, timedelta
import hashlib
import json

import pytest

from sovereign_hall.services.security_identity import (
    check_security_identity, parse_fund_identity,
)
from sovereign_hall.tests.test_investment_review_repairs import make_account, Market, scalar
from sovereign_hall.application.run_research_round import ResearchRoundCoordinator


def profile(ticker="510630", short="消费ETF华夏"):
    body = ("<meta charset='utf-8'><table class='info w790'>"
        "<tr><th>基金全称</th><td>上证主要消费交易型开放式指数发起式证券投资基金</td>"
        f"<th>基金简称</th><td>{short}</td></tr>"
        f"<tr><th>基金代码</th><td>{ticker}（主代码）<th>基金类型</th><td>指数型-股票</td></tr>"
        "<tr><th>基金管理人</th><td>华夏基金</td></tr></table>").encode()
    now = datetime.now().astimezone()
    receipt = dict(url=f"https://fundf10.eastmoney.com/jbgk_{ticker}.html", status=200,
        requested_at=now.isoformat(), captured_at=now.isoformat(),
        sha256=hashlib.sha256(body).hexdigest())
    return body, receipt, now


@pytest.mark.parametrize(("ticker", "claimed", "provider", "ok"), [
    ("688339", "亿华通", "亿华通-U", True), ("601888", "中国中免", "XD中国中免", True),
    ("688802", "沐曦股份", "沐曦股份-UW", True), ("601888", "中国中", "XD中国中免", False),
    ("510630", "消费ETF", "XD消费ETF", False)])
def test_stock_status_markers_only_strip_for_stocks(ticker, claimed, provider, ok):
    assert check_security_identity(ticker, claimed, dict(ticker=ticker, name=provider))["matches"] is ok


@pytest.mark.parametrize(("claimed", "provider"), [("京东方A", "京东方Ａ"), ("柳工", "柳    工"), ("五粮液", "五 粮 液")])
def test_only_typography_needs_no_external_alias(claimed, provider):
    assert check_security_identity("000528", claimed, dict(ticker="000528", name=provider))["matches"]
    assert not check_security_identity("000528", claimed, dict(ticker="000725", name=provider))["matches"]


def test_fund_aliases_preserve_theme_manager_and_code():
    body, receipt, now = profile()
    proof = parse_fund_identity(body, receipt, ticker="510630", now=now)
    quote = dict(ticker="510630", name="消费ETF华夏")
    assert check_security_identity("510630", "华夏消费ETF", quote, proof)["matches"]
    for alias in ["消费ETF", "上证消费ETF", "中证消费ETF", "消费ETF华夏"]:
        assert check_security_identity("510630", alias, quote, proof)["matches"]
    assert check_security_identity("510630", "消费ETF", quote, proof)["mode"] == "captured_fund_short_core"
    for other in ["华宝消费ETF", "家电ETF", "主要消费ETF联接", "消费50ETF", "医药ETF华夏"]:
        assert not check_security_identity("510630", other, quote, proof)["matches"]
    assert not check_security_identity("510630", "华夏消费ETF联接", quote, proof)["matches"]
    assert not check_security_identity("000528", "华夏消费ETF", dict(ticker="000528", name="柳工"), proof)["matches"]
    proof["aliases"].append("华宝消费ETF")
    assert not check_security_identity("510630", "华宝消费ETF", quote, proof)["matches"]


@pytest.mark.parametrize("fault", ["code", "host", "hash", "future", "stale", "order", "duplicate"])
def test_identity_source_fails_closed(fault):
    body, receipt, now = profile()
    if fault == "code":
        body = body.replace(b"510630", b"510300")
    elif fault == "host":
        receipt["url"] = receipt["url"].replace("fundf10.eastmoney.com", "example.com")
    elif fault == "hash":
        receipt["sha256"] = "0" * 64
    elif fault == "future":
        receipt["captured_at"] = (now + timedelta(seconds=1)).isoformat()
    elif fault == "stale":
        now += timedelta(hours=2)
    elif fault == "order":
        receipt["requested_at"] = (now + timedelta(seconds=1)).isoformat()
    elif fault == "duplicate":
        body += body
    if fault in {"code", "duplicate"}:
        receipt["sha256"] = hashlib.sha256(body).hexdigest()
    with pytest.raises(ValueError):
        parse_fund_identity(body, receipt, ticker="510630", now=now)


class NamedMarket(Market):
    async def get_current_quote(self, ticker):
        names = {"000725": "京东方Ａ", "000528": "柳    工", "510630": "消费ETF华夏",
                 "510300": "沪深300ETF", "510500": "中证500ETF",
                 "510050": "上证50ETF", "510180": "上证180ETF"}
        return {**await super().get_current_quote(ticker), "name": names[ticker]}


@pytest.mark.asyncio
async def test_screen_persists_proof_and_keeps_other_gates(tmp_path, monkeypatch):
    import sovereign_hall.services.security_identity as identity_module
    calls = []
    async def fetch(ticker):
        calls.append(ticker)
        body, receipt, now = profile(ticker)
        return parse_fund_identity(body, receipt, ticker=ticker, now=now)
    monkeypatch.setattr(identity_module, "fetch_fund_identity", fetch)
    db, sim = await make_account(tmp_path, market=NamedMarket())
    try:
        round_state = await ResearchRoundCoordinator(db).start(base_topic="identity", research_objective="screen")
        proposals = [dict(ticker=t, security_name=n, direction="long") for t,n in [
            ("000725", "京东方A"), ("000528", "另一证券"), ("510630", "华夏消费ETF"),
            ("510300", "华夏消费ETF"), ("510500", "华夏消费ETF"), ("510050", "华夏消费ETF"),
            ("510180", "华夏消费ETF")]]
        accepted, rejected = await sim.screen_proposal_lot_feasibility(proposals, round_id=round_state.id)
        assert [p["ticker"] for p in accepted] == ["000725", "510630", "510300", "510500", "510050"]
        assert [p["ticker"] for p in rejected] == ["000528", "510180"]
        assert calls == ["510630", "510300", "510500", "510050"]
        events = await (await db._connection.execute(
            "SELECT payload_json FROM round_events WHERE event_type='ProposalIdentityChecked' ORDER BY id")).fetchall()
        assert len(events) == 7
        proof = json.loads(events[2][0])["profile"]
        assert hashlib.sha256(base64.b64decode(proof["raw_body_base64"])).hexdigest() == proof["receipt"]["sha256"]
        assert await scalar(db, "SELECT count(*) FROM simulation_trades") == 0
        assert await scalar(db, "SELECT count(*) FROM execution_intents") == 0
        sim.quote_provider.price = 1000
        accepted, rejected = await sim.screen_proposal_lot_feasibility([proposals[0]])
        assert not accepted and rejected[0]["code"] == "proposal_lot_infeasible"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_proof_write_failure_cannot_release_candidate(tmp_path, monkeypatch):
    db, sim = await make_account(tmp_path, market=NamedMarket())
    try:
        state = await ResearchRoundCoordinator(db).start(base_topic="identity", research_objective="fail closed")
        await db._connection.execute("CREATE TRIGGER fail_identity BEFORE INSERT ON round_events "
            "WHEN NEW.event_type='ProposalIdentityChecked' BEGIN SELECT RAISE(ABORT,'proof write failed'); END")
        await db._connection.commit()
        with pytest.raises(Exception, match="proof write failed"):
            await sim.screen_proposal_lot_feasibility([dict(ticker="000725", security_name="京东方A", direction="long")], round_id=state.id)
        assert await scalar(db, "SELECT count(*) FROM simulation_trades") == 0
        assert await scalar(db, "SELECT count(*) FROM execution_intents") == 0
    finally:
        await db.close()
