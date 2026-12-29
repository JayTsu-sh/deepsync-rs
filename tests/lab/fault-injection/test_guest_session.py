import os
import unittest
from unittest.mock import patch
import guest_session
import nightly


class GuestSuite(unittest.TestCase):
    def test_smb_guest_routes_and_selection(self):
        cases = nightly.smb_inventory()
        supported = [c for c in cases if nightly.adapter_for(c) == "guest"]
        self.assertEqual(156, len(supported))
        self.assertEqual(54, sum(c.id.startswith("FI_RPC-") for c in supported))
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

    def test_guest_deadline_not_reset_by_partial_frames_or_restore(self):
        import json
        import time
        case = nightly.smb_inventory()[0]
        complete = json.dumps(dict(restored=True, restoration=dict(healthy=True, case=case.id),
                                   result={"id":case.id})).encode()+b"\n"
        end = json.dumps(dict(case=case.id, work_done=True)).encode()+b"\n"
        for parts, exception in (([(1800, complete)], None), ([(1801, complete)], TimeoutError),
                                 ([(1700, complete[:4]), (1801, complete[4:])], TimeoutError),
                                 ([(1799, end), (2999, complete)], None),
                                 ([(1799, end), (3000, complete)], nightly.RestoreFailed),
                                 ([(10, end+complete)], None), ([(5,end), (6,end)], nightly.RestoreFailed)):
            with self.subTest(parts=parts), patch.dict(os.environ, FI_GUEST_SOCKET="unused"), \
                    patch.object(guest_session, "ticket", return_value="unused"), \
                    patch.object(guest_session.socket, "socket") as connect:
                channel = connect.return_value.__enter__.return_value
                clock = [0]
                items = iter(parts)
                def read(_):
                    clock[0], payload = next(items)
                    return payload
                channel.makefile.return_value.__enter__.return_value.read1.side_effect = read
                with patch.object(time, "monotonic", side_effect=lambda: clock[0]):
                    if exception:
                        with self.assertRaises(exception):
                            guest_session.execute(case, total=1800)
                    else:
                        self.assertEqual(guest_session.execute(case, total=1800)["id"], case.id)

    def test_checkpoint_preflight_requires_readback_on_this_share(self):
        case = next(c for c in nightly.smb_inventory() if c.id=="FT_STD-CSYNC_LOC_CIFS-0001")
        proof = dict(case=case.id, endpoint="target", read_control=True, write_dac=True, protected=True,
                     written_sha256="a"*64, read_sha256="a"*64)
        guest_session.check_dacl(case.raw, proof)
        for change in (dict(case="other"),dict(endpoint="source"),dict(read_control=False),dict(write_dac=1),
                       dict(protected=False),dict(read_sha256="b"*64),dict(read_sha256="",written_sha256="")):
            with self.assertRaises(ValueError):
                guest_session.check_dacl(case.raw, dict(proof, **change))
        with self.assertRaises(ValueError):
            guest_session.check_dacl(case.raw, None)

    def test_guest_stream_end_and_fragmentation(self):
        import socket
        import time
        import threading
        import json
        end = json.dumps(dict(case="case", work_done=True)).encode()+b"\n"
        final = b'{"restored":true}'
        for payload in (final, final+b"\n", end+final, end+final+b"\n", end, b"", end+final[:-1]):
            with self.subTest(payload=payload):
                reader, writer = socket.socketpair()
                def send():
                    with writer:
                        for offset in range(0,len(payload),3):
                            writer.sendall(payload[offset:offset+3])
                thread = threading.Thread(target=send)
                with reader:
                    thread.start()
                    try:
                        if final in payload:
                            self.assertEqual(guest_session.receive(reader,"case",time.monotonic()+2),
                                             ({"restored":True},False))
                        else:
                            with self.assertRaises(ValueError):
                                guest_session.receive(reader,"case",time.monotonic()+2)
                    finally:
                        thread.join(timeout=2)
                        self.assertFalse(thread.is_alive())
