import asyncio
import unittest
from collections import deque

from main import BB_LENGTH, CandleState, bollinger


class TestBollingerLive(unittest.TestCase):
    def test_bands(self):
        closes = [float(i) for i in range(1, 21)]
        basis, upper, lower = bollinger(closes)
        self.assertAlmostEqual(basis, 10.5)
        self.assertGreater(upper, basis)
        self.assertLess(lower, basis)

    def test_one_alert_per_candle_and_reset_next_candle(self):
        state = CandleState()
        state.closed = deque([100.0] * 19, maxlen=19)
        state.open_time = 1000
        state.close = 100.0
        state.high = 100.0
        state.low = 100.0

        # كل القيم متساوية: upper=lower=100، أول تحديث يرسل الجهتين.
        upper, lower, _, _ = state.update(1000, 100.0, 101.0, 99.0)
        self.assertTrue(upper)
        self.assertTrue(lower)

        # داخل نفس الشمعة لا تكرار.
        upper, lower, _, _ = state.update(1000, 100.0, 102.0, 98.0)
        self.assertFalse(upper)
        self.assertFalse(lower)

        # شمعة جديدة تسمح بتنبيه جديد.
        upper, lower, _, _ = state.update(2000, 100.0, 101.0, 99.0)
        self.assertTrue(upper)
        self.assertTrue(lower)

    def test_seed_suppresses_old_touch(self):
        state = CandleState()
        state.seed(
            closed_closes=[100.0] * 19,
            open_time=1000,
            close=100.0,
            high=101.0,
            low=99.0,
        )
        self.assertTrue(state.upper_sent)
        self.assertTrue(state.lower_sent)

        upper, lower, _, _ = state.update(1000, 100.0, 102.0, 98.0)
        self.assertFalse(upper)
        self.assertFalse(lower)


if __name__ == "__main__":
    unittest.main()
