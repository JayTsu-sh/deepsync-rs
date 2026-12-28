import os
import unittest
from unittest.mock import patch
import guest_session
import nightly


class GuestSuite(unittest.TestCase):
    def test_inventory(self):
        cases = nightly.guest_inventory()
        self.assertEqual(len(cases), 55)
        self.assertEqual({s.raw["scenario"]["phase"] for s in cases},
                         {"scan.full", "scan.incremental", "scan.resume", "migrate.full", "migrate.incremental", "migrate.resume"})
        self.assertEqual(len({s.id for s in cases}), 55)
        for case in cases:
            self.assertNotEqual(case.raw["scenario"]["fault"], "normal")
        self.assertEqual(nightly.select_ids(cases, "guest-lisa", cases[-1].id), cases[-1:])

    @patch.dict(os.environ, {"ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.com/oidc"})
    def test_wrong_ticket_host(self):
        with self.assertRaisesRegex(ValueError, "issuer"):
            guest_session.ticket("case")

    def test_network_routing(self):
        direct = {c.id for c in nightly.network_inventory()}
        guest = {c.id for c in nightly.guest_inventory()}
        self.assertFalse(direct & guest)
        expected = {c.id for c in nightly.protocol_inventory() if c.id.startswith("FI_NET-")}
        self.assertEqual(expected, direct | {cid for cid in guest if cid.startswith("FI_NET-")})
        self.assertEqual(len(expected), 78)
        self.assertEqual(len(nightly.select_ids(nightly.network_inventory(), "network-lisa", min(direct))), 1)
