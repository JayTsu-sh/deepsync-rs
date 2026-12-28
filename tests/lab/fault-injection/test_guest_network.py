from io import BytesIO
from queue import Queue
import unittest

import guest_network as network


class TransportEvents(unittest.TestCase):
    def test_recovery_uses_product_duration(self):
        events = Queue()
        network.recovery_events(BytesIO(
            b"ignore misleading private message\n"
            b"WARN ClickHouse connection recovery started operation=1\n"
            b"INFO ClickHouse connection recovery finished \x1b[3mrecovery_ms\x1b[0m\x1b[2m=\x1b[0m843\n"), events)
        self.assertEqual(events.get_nowait()[0], "detected")
        outcome, _, elapsed = events.get_nowait()
        self.assertEqual((outcome, elapsed), ("finished", 843))
        self.assertTrue(events.empty())

    def test_no_missing_duration_or_exhaustion_counted_as_success(self):
        events = Queue()
        network.recovery_events(BytesIO(
            b"ClickHouse connection recovery window exhausted recovery_ms=3001\n"
            b"ClickHouse connection recovery finished\n"), events)
        self.assertEqual(events.get_nowait()[0], "exhausted")
        self.assertIsNone(events.get_nowait()[2])
