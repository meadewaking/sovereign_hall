"""Price barriers for a declared unit and a real entry quote."""
from __future__ import annotations

import math

HOLD_NEUTRAL_BAND = 0.05


def normalize_prediction_price_targets(*, decision: str, entry_price: float,
                                      target_price: float, stop_loss: float, unit: str,
                                      contract_take=None, contract_stop=None) -> tuple[float, float]:
    entry = float(entry_price)
    direction = decision.lower()
    if not math.isfinite(entry) or entry <= 0:
        raise ValueError('positive finite entry price required')
    if direction in ('hold', 'neutral', 'watch', '观望'):
        return round(entry * (1 + HOLD_NEUTRAL_BAND), 4), round(entry * (1 - HOLD_NEUTRAL_BAND), 4)
    if direction not in ('buy', 'long', 'sell', 'short'):
        raise ValueError('unsupported prediction direction')
    sign = -1 if direction in ('sell', 'short') else 1

    def barrier(raw, contract, side):
        if contract is not None:
            # Execution contracts store signed price returns (+take, -stop) for longs.
            change = float(contract)
            if change * side <= 0:
                raise ValueError('invalid signed contract return')
            value = entry * (1 + sign * change)
        elif unit == 'price':
            value = float(raw)
        elif unit in ('percentage_points', 'fraction'):
            change = abs(float(raw)) / (100 if unit == 'percentage_points' else 1)
            value = entry * (1 + sign * side * change)
        else:
            raise ValueError('prediction barrier unit is not specified')
        value = round(value, 4)
        if not math.isfinite(value) or value <= 0 or (value - entry) * sign * side <= 0:
            raise ValueError('invalid prediction barrier')
        return value

    return barrier(target_price, contract_take, 1), barrier(stop_loss, contract_stop, -1)
