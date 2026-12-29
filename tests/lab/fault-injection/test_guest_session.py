import os
import unittest
from unittest.mock import patch
import guest_session
import nightly


class GuestSuite(unittest.TestCase):
    def test_smb_guest_routes_and_selection(self):
        cases = nightly.smb_inventory()
        supported = [c for c in cases if nightly.adapter_for(c) == "guest"]
        self.assertEqual(102, len(supported))
        self.assertEqual({c.id for c in supported}, {c.id for c in cases if not c.id.startswith("FI_RPC-")})
        self.assertEqual(nightly.select_ids(cases, "smb-lisa", cases[0].id), cases[:1])
        with self.assertRaises(ValueError):
            nightly.select_ids(cases, "smb-lisa", nightly.protocol_inventory()[0].id)

    def test_inventory(self):
        cases = nightly.guest_inventory()
        self.assertEqual(len(cases), 63)
        self.assertEqual({s.raw["scenario"]["phase"] for s in cases},
                         {"scan.full", "scan.incremental", "scan.resume", "migrate.full", "migrate.incremental", "migrate.resume"})
        self.assertEqual(len({s.id for s in cases}), 63)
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

    def test_adapter_counts(self):
        from collections import Counter
        self.assertEqual(Counter(map(nightly.adapter_for, nightly.protocol_inventory())),
                         {"guest": 63, "runner-network": 48, "runner-normal": 36, "guest-storage": 48})
