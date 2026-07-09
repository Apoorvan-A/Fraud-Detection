"""Dashboard fan-out: the ConnectionManager broadcasts to all live sockets and prunes
ones whose send fails (a disconnected client must not wedge the broadcast loop)."""

from app.api.dashboard import ConnectionManager


class FakeWS:
    def __init__(self, fail: bool = False):
        self.sent: list[str] = []
        self.fail = fail
        self.accepted = False

    async def accept(self):
        self.accepted = True

    async def send_text(self, m: str):
        if self.fail:
            raise RuntimeError("client gone")
        self.sent.append(m)


async def test_broadcast_reaches_all_and_prunes_dead():
    mgr = ConnectionManager()
    a, b, dead = FakeWS(), FakeWS(), FakeWS(fail=True)
    for ws in (a, b, dead):
        await mgr.connect(ws)
    assert len(mgr.active) == 3

    await mgr.broadcast("hello")

    assert a.sent == ["hello"] and b.sent == ["hello"]
    assert dead not in mgr.active        # a failed send => pruned
    assert len(mgr.active) == 2


async def test_disconnect_removes_socket():
    mgr = ConnectionManager()
    a = FakeWS()
    await mgr.connect(a)
    mgr.disconnect(a)
    assert a not in mgr.active
