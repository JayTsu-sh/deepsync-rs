import os
import unittest
from unittest.mock import patch
import guest_session
import nightly


class GuestSuite(unittest.TestCase):
    def test_inventory(self):
        cases = nightly.guest_inventory()
        self.assertEqual(len(cases), 48)
        self.assertEqual({s.raw["scenario"]["phase"] for s in cases},
                         {"scan.full", "scan.incremental", "scan.resume"})
        self.assertEqual(len({s.id for s in cases}), 48)
        for case in cases:
            self.assertNotEqual(case.raw["scenario"]["fault"], "normal")
        self.assertEqual(nightly.select_ids(cases, "guest-lisa", cases[-1].id), cases[-1:])

    @patch.dict(os.environ, {"ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.com/oidc"})
    def test_wrong_ticket_host(self):
        with self.assertRaisesRegex(ValueError, "issuer"):
            guest_session.ticket("case")
