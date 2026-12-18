from pathlib import Path
import sys, struct

exec(compile(Path(__file__).with_name("common.py").read_text(), "common.py", "exec"))
shutil.copy2(here / "common.py", run / "common.py")


def fee():
    rates = [int(p.rpc("tx_pool_info")["min_fee_rate"], 16) for p in [a, b]]
    assert rates == [1000, 10000]
    low = tx(0, 1000)
    try:
        b.rpc("test_tx_pool_accept", low, "passthrough")
        raise AssertionError("not rejected")
    except RuntimeError as e:
        rejection = str(e)
    x = a.send(low)
    wait("low transaction accepted by sender", lambda: x in a.pool())
    time.sleep(1.6)
    prev = [p.status(x) for p in [a, b]]
    assert x not in b.pool() and x in a.pool()
    ctrl = b.send(tx(1, 50000))
    wait("control reached both", lambda: ctrl in a.pool() and ctrl in b.pool())
    hh = mine_follow(a, b, 6)
    assert all(n.status(t) == "committed" for n in [a, b] for t in [x, ctrl])
    assert all(
        a.rpc("get_block_by_number", hex(i)) == b.rpc("get_block_by_number", hex(i))
        for i in range(6, 12)
    )
    emit(
        "fee",
        rates=rates,
        reason=rejection,
        low=x,
        prior=prev,
        after=[n.status(x) for n in [a, b]],
        control=ctrl,
        tip=hh,
    )


def add_alert(config):
    return (
        config.replace("modules = [", 'modules = ["Alert", ', 1)
        + f'\n[alert_signature]\nsignatures_threshold = 1\npublic_keys = ["0x{pub}"]\n'
    )


def make_alert(i):
    text = f"Loopback devnet notice {i}"
    until = int((time.time() + 120) * 1000)
    u32 = lambda n: struct.pack("<I", n)
    fields = [
        struct.pack("<Q", until),
        u32(i),
        u32(0),
        u32(1),
        u32(len(text)) + text.encode(),
        b"",
        b"",
    ]
    body = b""
    offsets = b""
    for f in fields:
        offsets += u32(32 + len(body))
        body += f
    msg = u32(32 + len(body)) + offsets + body
    sig = key.sign_recoverable(bytes.fromhex(digest(msg)[2:]), hasher=None)
    return dict(
        id=hex(i),
        cancel="0x0",
        min_version=None,
        max_version=None,
        priority="0x1",
        notice_until=hex(until),
        message=text,
        signatures=["0x" + sig.hex()],
    )


def alerts(p):
    return [q["message"] for q in p.rpc("get_blockchain_info").get("alerts", [])]


def alert():
    def has_protocol(node):
        return any(r["id"] == "0x6e" for r in node.rpc("get_peers")[0]["protocols"])

    negotiated = [has_protocol(p) for p in (a, b)]
    sender = next((n for n in (a, b) if n.alert_enabled), None)
    receiver = b if sender is a else a
    delivered = None
    rpc_supported = None
    if sender:
        notice = make_alert(52)
        assert sender.rpc("get_blockchain_info")["chain"] == "ckb_dev"
        try:
            sender.rpc("send_alert", notice)
        except RuntimeError as exc:
            if exc.args[0][2].get("code") != -32601:
                raise
            rpc_supported = False
        else:
            rpc_supported = True
            wait("local notice", lambda: notice["message"] in alerts(sender), 5)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and notice["message"] not in alerts(receiver):
                time.sleep(0.1)
            delivered = notice["message"] in alerts(receiver)
    emit(
        "alert",
        advertised=[a.alert_enabled, b.alert_enabled],
        negotiated=negotiated,
        sender=sender.label if sender else None,
        send_alert=rpc_supported,
        delivered=delivered,
    )
    counts = []
    for it in range(3):
        split()
        peers()
        emit("renegotiated", session=it + 2, alert=[has_protocol(p) for p in (a, b)])
        time.sleep(0.18)
    for p in [a, b]:
        counts.append(
            len(
                [
                    l
                    for l in p.log.read_text().splitlines()
                    if "ProtocolSelectError" in l and "/ckb/alt" in l
                ]
            )
        )
    x = b.send(tx(7))
    wait("relay control", lambda: x in a.pool())
    confirm(a, b, [x])
    emit("reconnect", sessions=4, alt_error_counts=counts, delivered=delivered, control=x)


a = b = None
try:
    if kind == "alert":
        from coincurve import PrivateKey

        key = PrivateKey()
        pub = key.public_key.format(compressed=True).hex()
    setup()
    {"alert": alert, "fee": fee}[kind]()
    assert a.tip() == b.tip() and all(not p.rpc("get_banned_addresses") for p in [a, b])
    emit("done", A=index(a), B=index(b), bans=[0, 0])
finally:
    for p in [b, a]:
        if p:
            p.stop()
