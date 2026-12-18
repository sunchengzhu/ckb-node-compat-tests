#!/usr/bin/env python3
"""Isolated CKB Devnet. Standard secp256k1 signatures with disposable in-process test keys only."""
import os, sys, json, hashlib, time, signal, socket, traceback, re, shutil, subprocess, datetime, urllib.request, tomllib, contextlib
from pathlib import Path

sys.dont_write_bytecode = True
here = Path(__file__).resolve().parent
root = here.parents[1]
dev = root / "devnet"
if not __debug__:
    raise RuntimeError("Assertions must be enabled")
from coincurve import PrivateKey

binaries = {"A", "B"}
if len(sys.argv) not in (5, 6):
    raise SystemExit("Usage: limits.py PORT {main,many} PRODUCER RECEIVER [ENDPOINT]")
port = int(sys.argv[1])
mode = sys.argv[2]
labels = sys.argv[3:]
assert 42400 <= port <= 43590 and len(labels) in (2, 3) and set(labels) <= binaries
assert mode in {"main", "many"}
run = here / (f"run-{mode}-{port}-" + "-".join(labels))
run.mkdir(mode=0o700)
shutil.copy2(__file__, run / "limits.py")
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
events = []


def emit(event, **kw):
    obj = {
        "time": datetime.datetime.now().astimezone().isoformat(timespec="milliseconds"),
        "event": event,
        **kw,
    }
    events.append(obj)
    with (run / "events.jsonl").open("a") as f:
        print(json.dumps(obj), file=f)
    print(json.dumps(obj)[:430], flush=True)


def wait(name, fn, timeout=25, period=0.028):
    t0 = time.monotonic()
    while True:
        v = fn()
        if v:
            return v
        if time.monotonic() - t0 > timeout:
            raise TimeoutError(name)
        time.sleep(period)


def H(data):
    return hashlib.blake2b(data, digest_size=32, person=b"ckb-default-hash").digest()


def hx(o):
    return "0x" + o.hex()


def un(s):
    return bytes.fromhex(s[2:])


def u32(i):
    return i.to_bytes(4, "little")


def u64(i):
    return i.to_bytes(8, "little")


def vec(b):
    return u32(len(b)) + b


def table(*items):
    n = 4 * (len(items) + 1)
    offsets = []
    for item in items:
        offsets.append(u32(n))
        n += len(item)
    return u32(n) + b"".join(offsets) + b"".join(items)


def op_bytes(point):
    return un(point["tx_hash"]) + u32(int(point["index"], 16))


def witness(lock):
    return table(vec(lock), b"", b"")


# Derive the system script identifier from the Devnet template rather than a pinned release.
template = (dev / "sampleA/specs/dev.toml").read_text()
type_locks = {
    entry["lock"]["code_hash"]
    for entry in tomllib.loads(template)["genesis"]["issued_cells"]
    if entry["lock"].get("hash_type") == "type"
}
if len(type_locks) != 1:
    raise ValueError("Expected a single default secp256k1 type lock in Devnet genesis")
secp = type_locks.pop()
pergroup = 1 if mode == "many" else 32
keys = [PrivateKey() for i in range(pergroup)]
locks = [
    dict(code_hash=secp, hash_type="type", args=hx(H(k.public_key.format(compressed=True))[:20]))
    for k in keys
]
# Each transaction spends one cell per unique input lock and creates one secp output.
groups = 1500 if mode == "many" else 95
spec = template.replace("timestamp = 0", f"timestamp = {int(time.time()-600)*1000}")
# Remove default funded test accounts and example comments. Preserve the burn cell.
spec = spec[: spec.index("# issue for random generated")] + spec[spec.index("[params]") :]
funds = []
for n in range(groups):
    for i, lock in enumerate(locks):
        funds.append(
            (lock, (750000 if (n < 3 or n == groups - 1) and i == 0 else 1000) * 100000000)
        )
spec = spec.replace(
    "[params]\n",
    "".join(
        f'[[genesis.issued_cells]]\ncapacity = {capacity}\nlock.code_hash = "{secp}"\nlock.hash_type = "type"\nlock.args = "{lock["args"]}"\n'
        for lock, capacity in funds
    )
    + "[params]\n",
)
spec = spec.replace("max_block_cycles = 10_000_000_000", "max_block_cycles = 3_500_000_000")
assert tomllib.loads(spec)["pow"]["func"] == "Dummy"


class Node:
    def __init__(self, label, version, base, peer=None):
        self.label = label
        self.v = version
        self.port = base
        self.path = run / label
        self.log = run / (label + ".log")
        self.exe = dev / ("ckb" + version)
        self.proc = None
        sample = dev / ("sample" + version)
        (self.path / "specs").mkdir(parents=True)
        cfg = (
            (sample / "ckb.toml")
            .read_text()
            .replace(
                'filter = "info"',
                'filter = "info,ckb_relay=trace,ckb_sync=debug,ckb_tx_pool=debug,ckb_chain=debug"',
            )
            .replace("color = true", "color = false")
        )
        cfg = cfg.replace("0.0.0.0", "127.0.0.1").replace(
            "bootnodes = []", "bootnodes = []\ndns_seeds = []"
        )
        cfg = cfg.replace("modules = [", 'modules = ["IntegrationTest", "Indexer", ')
        cfg = (
            cfg.replace("max_outbound_peers = 8", "max_outbound_peers = 0")
            .replace("discovery_local_address = true", "discovery_local_address = false")
            .replace('"Discovery", ', "")
            .replace(', "HolePunching"', "")
        )
        cfg = cfg.replace(
            "connect_outbound_interval_secs = 15", "connect_outbound_interval_secs = 3"
        )
        cfg = cfg.replace("cache_size = 268435456", "cache_size = 67108864")
        old = 28614 if version == "A" else 28624
        cfg = cfg.replace(str(old), str(base)).replace(str(old + 1), str(base + 1))
        if peer:
            cfg = cfg.replace(
                "[network]",
                f'[network]\nwhitelist_only = true\nwhitelist_peers = ["/ip4/127.0.0.1/tcp/{peer.port+1}/p2p/{peer.id}"]',
                1,
            )
        d = tomllib.loads(cfg)
        net = d["network"]
        assert (
            net["listen_addresses"] == [f"/ip4/127.0.0.1/tcp/{base+1}"]
            and d["rpc"]["listen_address"] == f"127.0.0.1:{base}"
        )
        assert (
            net["bootnodes"] == net["dns_seeds"] == []
            and net["max_outbound_peers"] == 0
            and "Discovery" not in net["support_protocols"]
            and not net["upnp"]
        )
        assert all(p.startswith("/ip4/127.0.0.1/") for p in net.get("whitelist_peers", []))
        (self.path / "ckb.toml").write_text(cfg)
        (self.path / "specs/dev.toml").write_text(spec)
        shutil.copy2(sample / "default.db-options", self.path / "default.db-options")
        nodes[label] = self

    def rpc(self, m, *args):
        assert self.proc and self.proc.poll() is None, (self.label, "stopped")
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}",
            json.dumps({"id": 1, "jsonrpc": "2.0", "method": m, "params": args}).encode(),
            {"Content-Type": "application/json"},
        )
        with opener.open(req, timeout=45) as f:
            res = json.load(f)
        if "error" in res:
            raise RuntimeError((self.label, m, str(res["error"])[:700]))
        return res["result"]

    def start(self):
        for port_ in (self.port, self.port + 1):
            with socket.socket() as s:
                s.bind(("127.0.0.1", port_))
        with self.log.open("w") as log:
            self.proc = subprocess.Popen(
                [str(self.exe), "run", "--ba-advanced"],
                cwd=self.path,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env={**os.environ, "RAYON_NUM_THREADS": "4"},
            )

        def ready():
            if self.proc.poll() is not None:
                raise RuntimeError(self.log.read_text()[-500:])
            try:
                return self.rpc("local_node_info")
            except OSError:
                return None

        info = wait(self.label + " RPC", ready)
        self.id = info["node_id"]
        assert (
            self.rpc("get_blockchain_info")["chain"] == "ckb_dev"
            and not self.rpc("sync_state")["ibd"]
        )
        consensus = self.rpc("get_consensus")
        (run / f"consensus-{self.label}.json").write_text(json.dumps(consensus, indent=2))
        self.bounds = [int(consensus[k], 16) for k in ("max_block_bytes", "max_block_cycles")]
        assert self.bounds == [597000, 3500000000], self.bounds
        emit(
            "started",
            label=self.label,
            version=info["version"],
            port=self.port,
            pid=self.proc.pid,
            bounds=self.bounds,
            genesis=self.rpc("get_block_hash", "0x0"),
        )

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGINT)

    def closed(self):
        if self.proc:
            result = self.proc.wait(timeout=45)
            emit("stopped", label=self.label, rc=result, pid=self.proc.pid)
            assert result == 0

    def tip(self):
        obj = self.rpc("get_tip_header")
        return int(obj["number"], 16), obj["hash"]

    def pool(self):
        r = self.rpc("get_raw_tx_pool")
        return set(r["pending"] + r["proposed"])

    def st(self, h):
        r = self.rpc("get_transaction", h, "0x1")
        return r["tx_status"]["status"] if r else "unknown"

    def marker(self):
        return self.log.stat().st_size

    def since(self, pos):
        with self.log.open("rb") as f:
            f.seek(pos)
            return f.read().decode(errors="replace").splitlines()


nodes = {}


def prepare():
    global funding, dep
    g = a.rpc("get_block_by_number", "0x0")
    assert all(n.rpc("get_block_hash", "0x0") == g["header"]["hash"] for n in order)
    (run / "genesis.json").write_text(json.dumps(g, sort_keys=True))
    funding = []
    cell = g["transactions"][0]
    for j, out in enumerate(cell["outputs"]):
        if out["lock"] in locks:
            funding.append((dict(tx_hash=cell["hash"], index=hex(j)), out))
    assert len(funding) == len(funds)
    assert all(
        c["lock"] == lock and int(c["capacity"], 16) == amt
        for (pt, c), (lock, amt) in zip(funding, funds)
    )
    dep = dict(
        out_point=dict(tx_hash=g["transactions"][1]["hash"], index="0x0"), dep_type="dep_group"
    )


def make(group, count, payload=0):
    inputs = funding[group * pergroup : group * pergroup + count]
    assert len(inputs) == count and all(
        out["lock"] == locks[i] for i, (_, out) in enumerate(inputs)
    )
    amt = sum(int(out["capacity"], 16) for op, out in inputs) - 3_000_000
    data = hashlib.shake_256(b"ckb limits devnet").digest(payload)
    lock = locks[0]
    script = table(un(secp), b"\1", vec(un(lock["args"])))
    raw = table(
        u32(0),
        u32(1) + op_bytes(dep["out_point"]) + b"\1",
        u32(0),
        u32(count) + b"".join(u64(0) + op_bytes(op) for op, _ in inputs),
        table(table(u64(amt), script, b"")),
        table(vec(data)),
    )
    txid = H(raw)
    zero = witness(bytes(65))
    msg = H(txid + u64(len(zero)) + zero)
    witnesses = [witness(k.sign_recoverable(msg, hasher=None)) for k in keys[:count]]
    tx = dict(
        version="0x0",
        cell_deps=[dep],
        header_deps=[],
        inputs=[dict(previous_output=pt, since="0x0") for pt, out in inputs],
        outputs=[dict(capacity=hex(amt), lock=lock, type=None)],
        outputs_data=[hx(data)],
        witnesses=[hx(w) for w in witnesses],
    )
    size = len(table(raw, table(*(vec(w) for w in witnesses)))) + 4
    return hx(txid), tx, size


def topo(phase):
    def check():
        members = {n.id: n.label for n in order}
        result = {}
        for i, n in enumerate(order):
            peers = n.rpc("get_peers")
            want = {z.label for j, z in enumerate(order) if abs(j - i) == 1}
            seen = [members[p["node_id"]] for p in peers]
            assert set(seen) <= want and len(set(seen)) == len(seen)
            if set(seen) != want or not all(
                {"0x64", "0x65"} <= {x["id"] for x in p["protocols"]} for p in peers
            ):
                return
            result[n.label] = seen
        return result

    emit(
        "topology",
        phase=phase,
        edges=wait("peers", check),
        protocols={x["id"]: x["version"] for x in a.rpc("get_peers")[0]["protocols"]},
    )


def main():
    global a, b, c, order
    b = Node("B", labels[1], port + 2)
    b.start()
    a = Node("A", labels[0], port, b)
    a.start()
    order = [a, b]
    if len(labels) > 2:
        c = Node("C", labels[2], port + 4, b)
        c.start()
        order.append(c)
    topo("start")
    prepare()
    if mode == "many":
        proposals()
    else:
        size_and_cycles()
    for i in range(3):
        mine("after")
    topo("final")
    assert all(not n.rpc("get_banned_addresses") for n in order)
    emit("pass", mode=mode, versions=labels, all_tips=a.tip(), bans=[])


# Only the designated producer invokes the IntegrationTest mining interface.
def snap():
    return {n.label: n.marker() for n in order}


def trace(start):
    match = re.compile(
        r"(received msg (?:GetBlockProposal|BlockProposal|GetBlockTransactions|BlockTransactions|RelayTransactions|GetRelayTransactions|CompactBlock|RelayTransactionHashes)|missing transactions|reconstruction|failed.*verify|Received msg SendBlock)"
    )
    return {
        n.label: [
            (i + 1, x[:270])
            for i, x in enumerate(
                n.since(start[n.label]),
                start=len(n.log.read_bytes()[: start[n.label]].splitlines()),
            )
            if match.search(x)
        ]
        for n in order
    }


def share(height, bh, phase):
    committed = []
    for p in order:
        wait(f"{p.label} sync {height}", lambda: p.tip() == (height, bh), timeout=65)
        wait("pool caught up", lambda: p.rpc("tx_pool_info")["tip_hash"] == bh)
        wait("indexer caught up", lambda: (p.rpc("get_indexer_tip") or {}).get("block_hash") == bh)
        assert p.rpc("get_indexer_tip") == {"block_hash": bh, "block_number": hex(height)}
        raw = p.rpc("get_block", bh, "0x0", True)
        committed.append(raw)
        assert p.rpc("get_block_hash", hex(height)) == bh
        assert not p.rpc("get_banned_addresses")
    assert all(x == committed[0] for x in committed)
    encoded = un(committed[0]["block"])
    cycles = [int(i, 16) for i in committed[0]["cycles"]]
    assert len(encoded) <= a.bounds[0] and sum(cycles) <= a.bounds[1]
    obj = a.rpc("get_block", bh)
    assert not obj["uncles"]
    txids = [t["hash"] for t in obj["transactions"][1:]]
    assert len(txids) == len(cycles)
    (run / f"{height:03d}-{phase}.block").write_bytes(encoded)
    record = dict(
        height=height,
        phase=phase,
        hash=bh,
        bytes=len(encoded),
        cycles=sum(cycles),
        txs=len(txids),
        proposals=len(obj["proposals"]),
        size_percent=round(100 * len(encoded) / a.bounds[0], 6),
        cycle_percent=round(100 * sum(cycles) / a.bounds[1], 6),
        sha256=hashlib.sha256(encoded).hexdigest(),
        cycle_list=cycles,
        txids=txids,
        proposal_ids=obj["proposals"],
        all_raw_and_cycles_identical=True,
        peer_checks={
            n.label: dict(
                tip=n.tip(), index=n.rpc("get_indexer_tip"), bans=n.rpc("get_banned_addresses")
            )
            for n in order
        },
    )
    emit("block", **record)
    return record


def mine(phase, template=None):
    num, old = a.tip()
    wait("assembler ready", lambda: a.rpc("tx_pool_info")["tip_hash"] == old)
    if template:
        assert template["parent_hash"] == old
        bh = a.rpc("generate_block_with_template", template)
    else:
        bh = a.rpc("generate_block")
    return share(num + 1, bh, phase)


def registered(h, obj, size):
    assert a.rpc("send_transaction", obj, "passthrough") == h
    r = a.rpc("get_transaction", h, "0x1")
    assert r["tx_status"]["status"] == "pending"
    return int(r["cycles"], 16)


def confirm(phase, handles):
    txids = {x[0] for x in handles}
    assert len(txids) == len(handles)
    wait("all pools have signed txs", lambda: all(txids <= p.pool() for p in order), timeout=80)
    wait(
        "ready to propose",
        lambda: {h[:22] for h in txids} == set(a.rpc("get_block_template")["proposals"]),
    )
    rec = mine(phase + "-proposal")
    assert set(rec["proposal_ids"]) == {h[:22] for h in txids}
    mine(phase + "-gap")
    wait(
        "ready for commit",
        lambda: {x["hash"] for x in a.rpc("get_block_template")["transactions"]} == txids,
    )
    assert all(txids <= p.pool() for p in order)
    for p in order[1:]:
        for h in txids:
            assert p.rpc("remove_transaction", h)
    assert all(not (txids & p.pool()) for p in order[1:])
    emit(
        "removed-before-commit", phase=phase, ids=len(txids), absent_at=[n.label for n in order[1:]]
    )
    topo(phase + "-commit")
    mark = snap()
    start = time.monotonic()
    rec = mine(phase + "-commit")
    elapsed = time.monotonic() - start
    assert set(rec["txids"]) == txids
    for p in order:
        assert not txids & p.pool()
        assert all(p.st(h) == "committed" for h in txids)
    lines = trace(mark)
    emit(
        "commit-verified",
        phase=phase,
        removed=len(txids),
        inputs=sum(len(t["inputs"]) for _, t, _ in handles),
        measured_seconds_with_rpc=round(elapsed, 3),
        lines=lines,
    )
    return rec


def size_and_cycles():
    empty = mine("warmup")
    size_base = empty["bytes"]
    first = make(0, 1)
    registered(*first)
    confirm("secp", [first])
    byte_budget = a.bounds[0] - size_base - 64
    large = [
        make(1, 1, byte_budget // 2 - make(1, 1)[2]),
        make(2, 1, byte_budget - byte_budget // 2 - make(2, 1)[2]),
    ]
    for obj in large:
        registered(*obj)
    br = confirm("size", large)
    assert br["size_percent"] > 99.9
    selected = []
    cycles = 0
    group = 3
    while cycles + 55000000 < a.bounds[1]:
        item = make(group, pergroup)
        cycle = registered(*item)
        assert cycle < 55000000
        cycles += cycle
        selected.append(item)
        group += 1
    # Keep one input and a large genesis cell for a standard filler tx.
    available = a.bounds[1] - cycles
    count = min(pergroup, (available - 1800000) // 1665000)
    while count > 0:
        item = make(group, count)
        estimate = int(a.rpc("test_tx_pool_accept", item[1], "passthrough")["cycles"], 16)
        if cycles + estimate + 1800000 < a.bounds[1]:
            cycles += registered(*item)
            selected.append(item)
            break
        count -= 1
    remaining = byte_budget - sum(t[2] for t in selected)
    # First group's second test transaction uses a new wallet input successor,
    # so reserve a distinct large output in genesis for this filler.
    filler = make(groups - 1, 1, remaining - make(groups - 1, 1)[2])
    cycles += registered(*filler)
    selected.append(filler)
    emit(
        "joint-ready",
        count=len(selected),
        signatures=sum(len(x[1]["witnesses"]) for x in selected),
        cycles=cycles,
        estimate_bytes=sum(x[2] for x in selected) + size_base,
    )
    assert cycles <= a.bounds[1]
    br = confirm("joint", selected)
    assert br["size_percent"] > 99.9 and br["cycle_percent"] > 99.90 and br["cycles"] == cycles


def proposals():
    assert mode == "many"
    assert all(int(n.rpc("get_consensus")["max_block_proposals_limit"], 16) == 1500 for n in order)
    empty = mine("warmup")
    expected = a.bounds[0] - empty["bytes"] - 64
    addition = expected - sum(make(i, 1)[2] for i in range(groups))
    assert 0 < addition < 100000
    all_txs = [make(i, 1, addition if i == 0 else 0) for i in range(groups)]
    txids = [t[0] for t in all_txs]
    cost = 0
    for i, t in enumerate(all_txs):
        cost += registered(*t)
        if (i + 1) % 250 == 0:
            emit("admitted", n=i + 1, cycles=cost)
    assert len(set(txids)) == len({h[:22] for h in txids}) == 1500
    assert cost <= a.bounds[1]
    wait("all peers accept all", lambda: all(n.pool() == set(txids) for n in order), timeout=90)
    wait("all proposed", lambda: len(a.rpc("get_block_template")["proposals"]) == 1500)
    prop = mine("many-proposal")
    assert set(prop["proposal_ids"]) == {h[:22] for h in txids}
    mine("many-gap")
    wait("all ready", lambda: len(a.rpc("get_block_template")["transactions"]) == 1500)
    missing = txids[::2]
    assert len(missing) == 750
    for n in order[1:]:
        for h in missing:
            assert n.rpc("remove_transaction", h)
        assert n.pool() == set(txids[1::2])
    emit(
        "removed-before-commit",
        phase="many",
        ids=len(missing),
        absent_at=[n.label for n in order[1:]],
    )
    mark = snap()
    commit = mine("many-commit")
    assert (
        commit["cycles"] == cost
        and commit["size_percent"] > 99.9
        and set(commit["txids"]) == set(txids)
    )
    lines = trace(mark)
    emit("commit-verified", phase="many", removed=750, inputs=1500, lines=lines)
    for n in order:
        assert not n.pool()
        assert all(n.st(h) == "committed" for h in txids)


try:
    main()
except BaseException as e:
    emit("failed", error=repr(e)[:600])
    raise
finally:
    for n in nodes.values():
        n.stop()
    for n in nodes.values():
        n.closed()
