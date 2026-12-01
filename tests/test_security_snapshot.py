"""Quote-service size/liquidity/IOPV snapshot: parsing, rendering and screen attachment."""
import pytest

from sovereign_hall.tests.test_investment_review_repairs import Market, make_account

from sovereign_hall.run_discussion import format_committee_market_reference, format_security_snapshot
from sovereign_hall.services.market_data import MarketDataService


def record(ticker, kind, **fields):
    parts = ["0"] * 88
    parts[1], parts[2], parts[30], parts[61] = "名称", ticker, "20261124105101", kind
    for index, value in fields.items():
        parts[int(index[1:])] = str(value)
    return "v_x=\"" + "~".join(parts) + "\";"


ETF = record("588000", "ETF", f3=1.343, f4=1.298, f32=3.47, f37=744851, f38=5.28,
             f45=1412.44, f72=105170668200, f77=0.01, f78=1.3428, f81=1.2992)
STOCK = record("600000", "GP-A", f3=10.65, f4=10.75, f32=-0.93, f37=33064, f38=0.09,
               f39=6.85, f45=3547.07, f46=0.47)


def test_parse_etf_snapshot():
    snap = MarketDataService.parse_tencent_snapshot(ETF, "588000")
    assert snap["security_type"] == "etf" and snap["price"] == 1.343
    assert snap["market_value_yuan"] == pytest.approx(1412.44e8)
    assert snap["turnover_yuan"] == pytest.approx(744851e4)
    assert (snap["iopv"], snap["premium_pct"], snap["previous_nav"]) == (1.3428, 0.01, 1.2992)
    assert "pe" not in snap and snap["quoted_at"].startswith("2026-11-24T10:51:01+08:00")


def test_parse_stock_snapshot_and_reject_other_ticker():
    snap = MarketDataService.parse_tencent_snapshot(STOCK, "600000")
    assert (snap["pe"], snap["pb"]) == (6.85, 0.47) and "iopv" not in snap
    assert MarketDataService.parse_tencent_snapshot(STOCK, "600001") is None
    assert MarketDataService.parse_tencent_snapshot("v_x=\"1~a~600000\";", "600000") is None


def test_snapshot_renders_into_committee_reference():
    snap = MarketDataService.parse_tencent_snapshot(ETF, "588000")
    text = "\n".join(format_security_snapshot(snap))
    assert "场内规模约1412.44亿元" in text and "IOPV 1.3428，折溢价+0.01%" in text
    assert "累计成交额74.49亿元，换手率5.28%" in text and "不构成方向性证据" in text
    stock = "\n".join(format_security_snapshot(MarketDataService.parse_tencent_snapshot(STOCK, "600000")))
    assert "市盈率6.85" in stock and "市净率0.47" in stock and "IOPV 1" not in stock
    assert format_security_snapshot({}) == []
    reference = format_committee_market_reference({"take_profit": 0.1, "stop_loss": -0.05,
        "screening_quote": {"price": 1.343, "source": "s", "quoted_at": "t", "snapshot": snap}})
    assert "场内规模约1412.44亿元" in reference


class SnapshotMarket(Market):
    def __init__(self, snapshot):
        super().__init__()
        self.snapshot = snapshot

    async def get_current_quote(self, ticker):
        return {**await super().get_current_quote(ticker), "name": "浦发银行"}

    async def get_security_snapshot(self, ticker):
        if isinstance(self.snapshot, Exception):
            raise self.snapshot
        return self.snapshot


@pytest.mark.asyncio
@pytest.mark.parametrize("supplied,attached", [
    ("own", True), ("other", False), (None, False), (RuntimeError("down"), False)])
async def test_screen_attaches_snapshot_only_for_same_ticker(tmp_path, supplied, attached):
    own = MarketDataService.parse_tencent_snapshot(STOCK, "600000")
    supplied = {"own": own, "other": {**own, "ticker": "600001"}}.get(supplied, supplied)
    db, sim = await make_account(tmp_path, market=SnapshotMarket(supplied))
    try:
        accepted, rejected = await sim.screen_proposal_lot_feasibility(
            [dict(ticker="600000", security_name="浦发银行", direction="long")])
        assert len(accepted) == 1 and not rejected
        assert ("snapshot" in accepted[0]["screening_quote"]) is attached
    finally:
        await db.close()
