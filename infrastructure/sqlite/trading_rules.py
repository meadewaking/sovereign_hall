"""Security-specific execution constraints from the local book and instrument master."""
from datetime import datetime

from ...domain.portfolio.instruments import InstrumentProfile
from ...domain.portfolio.quote_freshness import MARKET_ZONE


def exchange_date(stamp):
    value = datetime.fromisoformat(str(stamp).replace('Z', '+00:00'))
    return (value.astimezone(MARKET_ZONE) if value.tzinfo else value).date().isoformat()


async def execution_profile(conn, ticker, lot_size=100):
    rules = {}
    if conn is not None:
        async with conn.execute('SELECT lot_size,min_first_buy_size,incremental_step,sell_odd_lot_rule,settlement '
                                'FROM instrument_master WHERE ticker=?', (ticker,)) as cursor:
            row = await cursor.fetchone()
            if row:
                rules = {key: row[key] for key in row.keys() if row[key] is not None}
    rules.setdefault('lot_size', lot_size)
    profile = InstrumentProfile.from_ticker(ticker, **rules)
    if profile.minimum_order < 1 or profile.order_step < 1 or profile.settlement not in ('T+1', 'T+0'):
        raise ValueError(f'Invalid execution rules for {ticker}')
    return profile


async def sellable_shares(conn, profile, held, session):
    if profile.settlement == 'T+0':
        return held
    # Naive timestamps in older books are Shanghai wall time. Aware timestamps
    # carry their own offset. Prefer the execution quote's time when available.
    async with conn.execute("SELECT shares,COALESCE(NULLIF(quote_fetched_at,''),traded_at) "
                            "FROM simulation_trades WHERE ticker=? AND direction='buy'", (profile.ticker,)) as cursor:
        locked = sum(row[0] for row in await cursor.fetchall() if exchange_date(row[1]) >= session)
    return max(0, held - locked)
