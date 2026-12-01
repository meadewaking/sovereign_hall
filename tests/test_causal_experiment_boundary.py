"""Regression for result loss after a completed real research comparison."""
import aiosqlite
import pytest

from sovereign_hall.scripts.run_causal_contract_experiment import audit_research_boundary


@pytest.mark.asyncio
async def test_actual_research_schema_does_not_need_a_simulation_service(tmp_path):
    from sovereign_hall.services.database import DatabaseService
    db = DatabaseService(str(tmp_path / 'research.db'))
    try:
        await db._init_db()
        result = await audit_research_boundary(await db._get_connection())
        assert result['boundary_valid']
        assert not result['boundary_schema']['simulation_trades']
        assert result['boundary_schema']['execution_intents']
        assert result['boundary_schema']['price_predictions']
        assert not any(result['persisted_counts'].values())
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_missing_required_schema_is_not_a_successful_empty_experiment():
    async with aiosqlite.connect(':memory:') as conn:
        result = await audit_research_boundary(conn)
        assert not result['boundary_valid']
        assert result['missing_required_tables'] == ['execution_intents', 'price_predictions']


@pytest.mark.asyncio
@pytest.mark.parametrize('table', ['execution_intents', 'simulation_trades', 'price_predictions', 'paper_fills'])
async def test_any_execution_or_prediction_row_fails_boundary(table):
    async with aiosqlite.connect(':memory:') as conn:
        for name in {'execution_intents', 'price_predictions', table}:
            await conn.execute('CREATE TABLE ' + name + ' (id INTEGER)')
        await conn.execute('INSERT INTO ' + table + ' VALUES (1)')
        result = await audit_research_boundary(conn)
        assert result['persisted_counts'][table] == 1
        assert not result['boundary_valid']
