"""Loopback-only signed integration tests. Only generated Devnet cells and throwaway signers."""

from pathlib import Path
import os, time, json, sys, subprocess, hashlib, re, socket, signal, shutil, tomllib, urllib.request, datetime, collections
from threading import Thread
from http.server import HTTPServer, BaseHTTPRequestHandler

here = Path(__file__).resolve().parent
base = here.parents[1] / "devnet"
os.umask(0o077)
os.chdir(here)
os.environ["RAYON_NUM_THREADS"] = os.environ["TOKIO_WORKER_THREADS"] = "2"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
if not __debug__:
    raise RuntimeError("Assertions must be enabled")
if len(sys.argv) != 3 or sys.argv[2] not in ("A", "B"):
    raise SystemExit("Usage: signed.py PORT {A,B}")
port = int(sys.argv[1])
assert 41300 <= port <= 42270
entry = port + 29
run = here / datetime.datetime.now().strftime("run-%Y%m%d-%H%M%S")
run.mkdir()
for name in ["signed.py", "sdk.mjs"]:
    shutil.copy2(here / name, run / name)
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
rpc_path = run / "rpc.jsonl"
sdk_path = run / "sdk.jsonl"
txs = {}
logs = []
reports = []


def record(path, data):
    with path.open("a") as f:
        print(json.dumps(dict(ts=time.time(), **data), separators=(",", ":")), file=f)


def event(name, **data):
    z = dict(step=name, **data)
    reports.append(z)
    record(run / "events.jsonl", z)
    print(name, json.dumps(data)[:300], flush=True)


def wait(check, desc="condition", timeout=40):
    start = time.monotonic()
    while True:
        v = check()
        if v:
            return v
        if time.monotonic() - start > timeout:
            raise TimeoutError(desc)
        time.sleep(0.012)


def req(port, doc):
    assert 41300 <= port <= 42299
    request = urllib.request.Request(
        "http://127.0.0.1:" + str(port),
        json.dumps(doc).encode(),
        {"Content-Type": "application/json"},
    )
    with opener.open(request, timeout=8) as r:
        return json.load(r)


def msg(m, *args):
    return dict(id=1, jsonrpc="2.0", method=m, params=args)


def result(r, m):
    assert "result" in r, (m, r)
    return r["result"]


def stat(r):
    return (r or {}).get("tx_status", {}).get("status", "unknown")


def point(h, index=0):
    return {"tx_hash": h, "index": hex(index)}


def make_spec(locks):
    s = (base / "sampleA/specs/dev.toml").read_text()
    s = s[: s.index("# issue for random")] + s[s.index("[params]") :]
    s = s.replace("timestamp = 0", "timestamp = " + str(int(time.time() - 300) * 1000))
    s = s.replace("ckb-compat-dev", "signed-ckb-devnet-" + os.urandom(10).hex())
    s = s.replace("genesis_epoch_length = 10", "genesis_epoch_length = 5").replace(
        "epoch_duration_target = 80", "epoch_duration_target = 40"
    )
    issued = ""
    for i, l in enumerate(locks):
        for n in range(15):
            issued += f"""[[genesis.issued_cells]]
capacity = {(1000+n+100*i)*10**8}
lock.code_hash = "{l['code_hash']}"
lock.hash_type = "type"
lock.args = "{l['args']}"

"""
    s = s.replace("[params]", issued + "[params]")
    assert tomllib.loads(s)["pow"]["func"] == "Dummy"
    return s


class Node:
    def __init__(self, label, v, delta):
        self.proc = None
        self.v = v
        self.port = port + delta
        self.label = label
        self.path = run / label
        self.log = run / (label + ".log")

    def start(self, spec):
        p = self.port
        for t in (p, p + 1):
            with socket.socket() as s:
                s.bind(("127.0.0.1", t))
        (self.path / "specs").mkdir(parents=True)
        sample = base / ("sample" + self.v)
        cf = (
            (sample / "ckb.toml")
            .read_text()
            .replace("0.0.0.0", "127.0.0.1")
            .replace("color = true", "color = false")
            .replace('filter = "info"', 'filter = "info,ckb_relay=debug,ckb_tx_pool=debug"')
        )
        cf = cf.replace("modules = [", 'modules = ["IntegrationTest", "Indexer", ').replace(
            "bootnodes = []", "bootnodes = []\ndns_seeds = []"
        )
        cf = cf.replace(
            "connect_outbound_interval_secs = 15", "connect_outbound_interval_secs = 900"
        ).replace("max_outbound_peers = 8", "max_outbound_peers = 2")
        cf = cf.replace("cache_size = 268435456", "cache_size = 67108864").replace(
            "discovery_local_address = true", "discovery_local_address = false"
        )
        cf = cf.replace('"Discovery", ', "").replace(', "HolePunching"', "")
        cf = re.sub(r"286[12]4", str(p), cf)
        cf = re.sub(r"286[12]5", str(p + 1), cf)
        cf = (
            cf.split("[block_assembler]")[0]
            + f"""[block_assembler]
code_hash = "{locks[0]['code_hash']}"
args = "0x{(p%256).to_bytes(1,'big').hex()*20}"
hash_type = "type"
message = "0x"
"""
        )
        data = tomllib.loads(cf)
        assert data["rpc"]["listen_address"] == "127.0.0.1:" + str(p) and data["network"][
            "listen_addresses"
        ] == [f"/ip4/127.0.0.1/tcp/{p+1}"]
        assert (
            not data["network"]["dns_seeds"]
            and not data["network"]["bootnodes"]
            and "Discovery" not in data["network"]["support_protocols"]
        )
        (self.path / "specs/dev.toml").write_text(spec)
        (self.path / "ckb.toml").write_text(cf)
        shutil.copy2(sample / "default.db-options", self.path / "default.db-options")
        with self.log.open("w") as f:
            self.proc = subprocess.Popen(
                [str(base / ("ckb" + self.v)), "run", "--ba-advanced"],
                cwd=self.path,
                stdout=f,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

        def ready():
            if self.proc.poll() is not None:
                raise RuntimeError(self.log.read_text()[-2400:])
            try:
                return self.rpc("local_node_info")
            except OSError:
                return None

        info = wait(ready, "boot", 20)
        self.id = info["node_id"]
        self.version = info["version"]
        assert (
            self.rpc("get_blockchain_info")["chain"] == "ckb_dev"
            and not self.rpc("sync_state")["ibd"]
        )
        assert not self.rpc("get_peers")
        event(
            "start",
            label=self.label,
            version=self.version,
            pid=self.proc.pid,
            rpc=self.port,
            genesis=self.tip(),
        )

    def rpc(self, m, *args):
        assert self.proc and self.proc.poll() is None
        r = req(self.port, msg(m, *args))
        return result(r, m)

    def tip(self):
        h = self.rpc("get_tip_header")
        return (int(h["number"], 16), h["hash"])

    def stop(self):
        if self.proc is None or self.proc.poll() != None:
            return
        self.proc.send_signal(signal.SIGINT)
        code = self.proc.wait(timeout=25)
        event("stop", label=self.label, pid=self.proc.pid, exit=code)

    def ready(self, h, index=False):
        def ok():
            return (
                self.tip()[1] == h
                and self.rpc("tx_pool_info")["tip_hash"] == h
                and (not index or (self.rpc("get_indexer_tip") or {}).get("block_hash") == h)
            )

        wait(ok, "tip " + self.label + " " + h)

    def mine(self, n=1, followers=[]):
        for _ in range(n):
            tip = self.tip()
            self.ready(tip[1])
            h = self.rpc("generate_block")
            assert self.tip() == (tip[0] + 1, h)
            for node in followers:
                node.ready(h)
        return h

    def pool(self):
        p = self.rpc("get_raw_tx_pool")
        return set(p["proposed"] + p["pending"])

    def status(self, h):
        return stat(self.rpc("get_transaction", h))

    def connect(self, other):
        self.rpc("add_node", other.id, "/ip4/127.0.0.1/tcp/" + str(other.port + 1))

        def connected():
            for a, b in ((self, other), (other, self)):
                peers = a.rpc("get_peers")
                assert all(x["node_id"] in {s.id for s in nodes} for x in peers)
                if not any(
                    p["node_id"] == b.id and {"0x64", "0x65"} <= {x["id"] for x in p["protocols"]}
                    for p in peers
                ):
                    return False
            return True

        wait(connected, "single connection", 18)
        event("connect", src=self.label, dst=other.label)

    def disconnect(self, other):
        self.rpc("remove_node", other.id)
        wait(
            lambda: not any(x["node_id"] == self.id for x in other.rpc("get_peers"))
            and not any(x["node_id"] == other.id for x in self.rpc("get_peers")),
            "split",
        )
        event("disconnect", src=self.label, dst=other.label)


class Proxy(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        assert 0 < n < 2000000
        d = json.loads(self.rfile.read(n))
        m = d["method"]
        assert m.startswith(("get_", "verify_", "dao_")) or m in (
            "calculate_dao_maximum_withdraw",
            "send_transaction",
            "test_tx_pool_accept",
            "estimate_cycles",
            "estimate_fee_rate",
            "tx_pool_info",
        ), m
        node = [a, b][len(logs) % 2]
        assert node.proc.poll() is None
        r = req(node.port, d)
        data = json.dumps(r).encode()
        row = {"step": phase, "backend": node.label, "query": d, "res": r}
        logs.append(row)
        record(rpc_path, row)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def sdk(op, **kwargs):
    d = dict(op=op, **kwargs)
    process.stdin.write(json.dumps(d) + "\n")
    process.stdin.flush()
    r = json.loads(process.stdout.readline())
    record(sdk_path, dict(step=phase, cmd=d, res=r))
    return result(r, op)


def align(node):
    if [a, b][len(logs) % 2] != node:
        result(req(entry, msg("get_tip_header")), "pad")


def rawpair(m, *args):
    align(a)
    pair = []
    for node in (a, b):
        pair.append(req(entry, msg(m, *args)))
        assert logs[-1]["backend"] == node.label
    return pair


def pair(m, *args, equal=True):
    x = [result(r, m) for r in rawpair(m, *args)]
    if equal:
        assert x[0] == x[1], (m, str(x)[:2000])
    return x


def check_tip():
    h = a.tip()[1]
    for p in (a, b):
        p.ready(h, True)
    assert pair("get_indexer_tip")[0]["block_hash"] == pair("get_tip_header")[0]["hash"] == h
    assert a.rpc("get_block_by_number", hex(a.tip()[0])) == b.rpc(
        "get_block_by_number", hex(b.tip()[0])
    )
    return h


def live(pt, pool, status, block=None):
    x, y = pair("get_live_cell", pt, True, pool, equal=False)
    assert x["status"] == y["status"] == status and x["cell"] == y["cell"]
    fields = {}
    for role, value in [("first", x), ("second", y)]:
        fields[role] = value.get("block_hash", "absent")
        if value.get("block_hash") is not None:
            assert value["block_hash"] == block
    event("cell_field", status=status, include_pool=pool, block_hash=fields)
    return x


def sign(key, from_, to, inputs, **kwargs):
    s = sdk("sign", key=key, inputs=inputs, to=to, **{"from": from_}, **kwargs)
    assert s["sigBytes"] == 65 and len(s["tx"]["witnesses"][0]) >= 132
    txs[key] = dict(s, who=to)
    event("signed", key=key, hash=s["hash"], fee=s["fee"], inputs=inputs)
    return s["hash"]


def mark(label):
    global phase
    phase = label


def positive(key, source, target):
    tr = txs[key]
    h = tr["hash"]
    mark("submit-" + key)
    # Admission is read-only. Pool membership below proves P2P transfer.
    accepted = pair("test_tx_pool_accept", tr["tx"], "passthrough")[0]
    assert int(accepted["cycles"], 16) > 10000 and int(accepted["fee"], 16) == int(tr["fee"], 16)
    for p in (a, b):
        assert h not in p.pool()
    assert len(a.rpc("get_peers")) == len(b.rpc("get_peers")) == 1 and not c.rpc("get_peers")
    align(source)
    before = len(logs)
    ti = time.monotonic()
    assert sdk("send", key=key)["hash"] == h
    assert (
        len(logs) == before + 1
        and logs[-1]["backend"] == source.label
        and logs[-1]["query"]["method"] == "send_transaction"
    )
    wait(lambda: h in source.pool() and h in target.pool(), "relay")
    delay = time.monotonic() - ti
    mark("pending-" + key)
    assert a.status(h) == b.status(h) == "pending"
    for pr in pair("get_raw_tx_pool", equal=False):
        assert h in pr["pending"]
    snap = read_state(key, "pending")
    event(
        "p2p",
        key=key,
        sender=source.label,
        receiver=target.label,
        delay_s=round(delay, 4),
        cycles=accepted["cycles"],
        before_mining=snap,
    )
    for _ in range(8):
        target.mine(1, [source])
        if a.status(h) == b.status(h) == "committed":
            break
    mark("committed-" + key)
    check_tip()
    snap = read_state(key, "committed")
    event(
        "committed",
        key=key,
        miner=target.label,
        block=snap["created"],
        height=snap["number"],
        cycles=snap["cycles"],
    )
    return snap


def read_state(key, expected, show=True):
    tr = txs[key]
    h = tr["hash"]
    pt = point(h)
    s = sdk("read", who=tr["who"], pt=pt)
    assert s["status"] == expected and s["tip"] == a.tip()[1] == b.tip()[1], (key, s)
    assert s["indexed"] == s["chainLive"] == (expected == "committed" and show)
    assert s["live"] == ((expected == "pending" or expected == "committed") and show)
    if expected == "committed":
        assert (
            s["history"] and s["grouped"] and s["created"] == pair("get_block_hash", s["number"])[0]
        )
        assert all(q["blockNumber"] == s["number"] for q in s["history"])
        record_tx = pair("get_transaction", h)[0]
        assert record_tx["transaction"]["witnesses"] == tr["tx"]["witnesses"]
        assert h in [t["hash"] for t in pair("get_block_by_number", s["number"])[0]["transactions"]]
    else:
        assert not s["history"] and not s["grouped"]
    for pool in [True, False]:
        ok = s["live"] if pool else s["chainLive"]
        live(pt, pool, "live" if ok else "unknown", s.get("created") if ok else None)
    return s


def rejected(key, valid):
    mark("spent-input-" + key)
    h = txs[key]["hash"]
    tx = txs[key]["tx"]
    failed = rawpair("send_transaction", tx, "passthrough")
    codes = [r["error"]["code"] for r in failed]
    assert all("error" in reply for reply in failed), failed
    for p in [a, b]:
        assert h not in p.pool() and p.status(txs[valid]["hash"]) == "committed"
    assert check_tip()
    event(
        "spent_input_rejected",
        key=key,
        valid=valid,
        codes=codes,
        errors=[r["error"]["message"][:170] for r in failed],
    )


def proof(key):
    h = txs[key]["hash"]
    out = {}
    for k in ("transaction_proof", "transaction_and_witness_proof"):
        z = pair("get_" + k, [h])[0]
        assert pair("verify_" + k, z)[0] == [h]
        out[k] = z
    return out


def write_event(name, **data):
    (run / name).write_text(json.dumps(data, indent=2) + "\n")


def setup():
    global process, server, locks, issued
    process = subprocess.Popen(
        ["node", "sdk.mjs", str(entry)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    client = json.loads(process.stdout.readline())

    locks = client["locks"]
    spec = make_spec(locks)
    event("sdk", **client)
    for p in nodes:
        p.start(spec)
    assert a.tip() == b.tip() == c.tip()
    server = HTTPServer(("127.0.0.1", entry), Proxy)
    Thread(target=server.serve_forever, daemon=True).start()
    g = pair("get_block_by_number", "0x0")[0]["transactions"]
    first = g[0]
    idxs = [
        [point(first["hash"], i) for i, t in enumerate(first["outputs"]) if t["lock"] == l]
        for l in locks
    ]
    assert all(len(x) == 15 for x in idxs), idxs
    issued = idxs
    intro = sdk(
        "init", genesis=dict(hash=first["hash"], outputs=first["outputs"]), depGroup=g[1]["hash"]
    )
    event("contracts", **intro)
    a.connect(b)
    a.mine(5, [b])
    check_tip()
    assert not c.rpc("get_peers")


def transfers():
    mark("build-transfers")
    for f, (source, target) in enumerate([(a, b), (b, a)]):
        key = "pay-" + source.label
        sourcept = issued[f][0] if f == 0 else point(txs["pay-A"]["hash"])
        sign(key, f, 1 - f, [sourcept], amount=str((321 if f == 0 else 150) * 10**8))
        sign(
            "double-" + source.label,
            f,
            1 - f,
            [sourcept],
            amount=str((101 if f == 0 else 75) * 10**8),
        )
        pair("test_tx_pool_accept", txs["double-" + source.label]["tx"], "passthrough")
        positive(key, source, target)
        proof(key)
        live(sourcept, False, "unknown")
        rejected("double-" + source.label, key)
        assert not a.rpc("get_banned_addresses") and not b.rpc("get_banned_addresses")
    read_state("pay-A", "committed", False)


def fork(issuer):
    mark("same-old-chain")
    c.connect(b)
    c.ready(a.tip()[1], True)
    c.disconnect(b)
    assert c.tip() == a.tip() == b.tip()
    source, target = (a, b) if issuer == 0 else (b, a)
    who = 1 - issuer
    common = sign("same", issuer, who, [issued[issuer][3]], amount=str(200 * 10**8))
    drop = sign("loses", who, issuer, [issued[who][4]], amount=str(189 * 10**8))
    win = sign("wins", who, issuer, [issued[who][4]], amount=str(311 * 10**8))
    tx1 = positive("same", source, target)
    tx2 = positive("loses", target, source)
    old = {"same": proof("same"), "loses": proof("loses")}
    prev = check_tip()
    assert not c.rpc("get_peers")
    mark("alternative")
    c.mine(2)
    for key in ("same", "wins"):
        assert c.rpc("send_transaction", txs[key]["tx"], "passthrough") == txs[key]["hash"]
    c.mine(10)
    assert c.status(common) == c.status(win) == "committed"
    assert a.tip() == b.tip() and a.tip()[0] < c.tip()[0]
    event(
        "fork",
        old=a.tip(),
        new=c.tip(),
        new_node=c.version,
        old_txs=[common, drop],
        replacement=win,
    )
    mark("switch")
    selected = b if issuer == 0 else a
    other = a if issuer == 0 else b
    c.connect(selected)
    selected.ready(c.tip()[1], True)
    h = selected.mine(1, [c, other])
    assert check_tip() == c.tip()[1] == h
    c.disconnect(selected)
    assert not c.rpc("get_peers")
    after = {
        k: read_state(k, "committed" if k != "loses" else "unknown")
        for k in ("same", "wins", "loses")
    }
    assert after["same"]["created"] != tx1["created"]
    for k, original in old.items():
        assert len({p["block_hash"] for p in original.values()}) == 1
        oldhash = original["transaction_proof"]["block_hash"]
        for reply in rawpair("get_fork_block", oldhash):
            oldblock = reply.get("result")
            if oldblock:
                assert txs[k]["hash"] in {u["hash"] for u in oldblock["transactions"]}
                assert pair("get_block_hash", oldblock["header"]["number"])[0] != oldhash
        for suffix, z in original.items():
            checked = rawpair("verify_" + suffix, z)
            requested = rawpair("get_" + suffix, [txs[k]["hash"]], oldhash)
            for reply in checked:
                if reply.get("result") is not None:
                    assert reply["result"] == [txs[k]["hash"]]
            event(
                "old_proof",
                key=k,
                kind=suffix,
                old_block=oldhash,
                verification=checked,
                regeneration=requested,
            )
    for k in ("same", "wins"):
        proof(k)
    event(
        "reorg_verified",
        tip=h,
        same_old=tx1["created"],
        same_new=after["same"]["created"],
        dropped=after["loses"]["status"],
        winner=after["wins"]["created"],
    )
    check_tip()


def dao(issuer):
    source, target = (a, b) if issuer == 0 else (b, a)
    mark("dao")
    amt = 650 * 10**8
    h = sign(
        "dao-deposit",
        issuer,
        issuer,
        [issued[issuer][5]],
        amount=str(amt),
        type=True,
        data="0x" + "00" * 8,
    )
    d = positive("dao-deposit", source, target)
    proof("dao-deposit")
    datum = "0x" + int(d["number"], 16).to_bytes(8, "little").hex()
    t = sign(
        "dao-prepare",
        issuer,
        issuer,
        [point(h), point(h, 1)],
        amount=str(amt),
        type=True,
        data=datum,
        headerDeps=[d["created"]],
    )
    p = positive("dao-prepare", target, source)
    proof("dao-prepare")
    mark("dao-verify")
    read_state("dao-deposit", "committed", False)
    maxcap = pair("calculate_dao_maximum_withdraw", point(h), p["created"])[0]
    assert pair("calculate_dao_maximum_withdraw", point(h), point(t))[0] == maxcap
    assert int(maxcap, 16) > amt
    claim = sign(
        "dao-claim", issuer, issuer, [point(t)], claim=True, headerDeps=[d["created"], p["created"]]
    )
    info = txs["dao-claim"]
    assert int(info["tx"]["outputs"][0]["capacity"], 16) + int(info["fee"], 16) == int(maxcap, 16)
    assert int(info["tx"]["inputs"][0]["since"], 16) & 0x2000000000000000
    pre = rawpair("test_tx_pool_accept", info["tx"], "passthrough")
    assert all("error" in r for r in pre), pre
    since = int(info["tx"]["inputs"][0]["since"], 16)
    unlock_epoch = since & 0xFFFFFF
    event(
        "dao-calculation",
        deposit_shannons=amt,
        max_shannons=int(maxcap, 16),
        profit=int(maxcap, 16) - amt,
        since=hex(since),
        min_epoch=unlock_epoch,
        early_codes=[x["error"]["code"] for x in pre],
    )
    mark("dao-maturity")
    tip = source.tip()
    mine_count = 0
    while int(source.rpc("get_tip_header")["epoch"], 16) & 0xFFFFFF <= unlock_epoch:
        source.mine(1, [target])
        mine_count += 1
        assert mine_count < 2400
        if mine_count % 150 == 0:
            print("dao blocks", mine_count, flush=True)
    check_tip()
    event(
        "dao-matured",
        added=mine_count,
        first=tip,
        last=source.tip(),
        epoch=source.rpc("get_tip_header")["epoch"],
    )
    payout = positive("dao-claim", source, target)
    proof("dao-claim")
    assert int(payout["capacity"], 16) == int(maxcap, 16) - int(info["fee"], 16)
    read_state("dao-prepare", "committed", False)
    event("dao-claimed", hash=claim, block=payout["created"], amount=int(payout["capacity"], 16))


def audit(snapshot):
    mark("paged-" + snapshot)
    current = check_tip()
    res = {}
    for method, args in [
        ("estimate_fee_rate", []),
        ("estimate_fee_rate", ["high_priority", True]),
        ("get_fee_rate_statistics", ["0xa"]),
    ]:
        ab = rawpair(method, *args)
        res[method + str(args)] = [x.get("result", x.get("error")) for x in ab]
    for who in [0, 1]:
        for m, flag in [
            ("get_cells", None),
            ("get_transactions", False),
            ("get_transactions", True),
        ]:
            key = {"script": locks[who], "script_type": "lock", "script_search_mode": "exact"}
            if flag != None:
                key.update(group_by_transaction=flag)
            for direction, first in [("asc", a), ("desc", b)]:
                whole = pair(m, key, direction, "0x80")[0]["objects"]
                cur = None
                pages = []
                routes = []
                align(first)
                for _ in range(60):
                    page = result(
                        req(entry, msg(m, key, direction, "0x3", *([cur] if cur else []))), m
                    )
                    pages.extend(page["objects"])
                    routes.append(logs[-1]["backend"])
                    if len(page["objects"]) < 3:
                        break
                    assert page["last_cursor"] != cur
                    cur = page["last_cursor"]
                assert pages == whole and len(whole) > 4 and set(routes) == {"A", "B"}, (
                    m,
                    who,
                    flag,
                    direction,
                    first.label,
                    len(whole),
                    len(pages),
                )
                event(
                    "cursor",
                    snapshot=snapshot,
                    who=who,
                    method=m,
                    grouped=flag,
                    direction=direction,
                    rows=len(whole),
                    routes=routes,
                )
    assert check_tip() == current
    event("fee", snapshot=snapshot, rates=res)


def finalize():
    if server:
        server.shutdown()
        server.server_close()
    if process:
        process.stdin.close()
        process.wait(timeout=8)
    for p in reversed(nodes):
        try:
            p.stop()
        except Exception as ex:
            if p.proc and p.proc.poll() is None:
                p.proc.kill()
                p.proc.wait()
            print(str(ex))
    write_event(
        "records.json",
        events=reports,
        txs=txs,
        proxy={
            "port": entry,
            "rpc_count": len(logs),
            "methods": collections.Counter(x["query"]["method"] for x in logs),
        },
    )


a = Node("A", "A", 0)
b = Node("B", "B", 4)
c = Node("C", sys.argv[2], 8)
nodes = [a, b, c]
server = process = None
phase = "init"
if __name__ == "__main__":
    try:
        setup()
        transfers()
        idx = 0 if c.v == "A" else 1
        fork(idx)
        audit("reorg")
        dao(idx)
        audit("claim")
        for nd in nodes:
            assert not nd.rpc("get_banned_addresses")
        assert len(a.rpc("get_peers")) == len(b.rpc("get_peers")) == 1 and not c.rpc("get_peers")
        event(
            "done",
            tip=a.tip(),
            bans=[len(nd.rpc("get_banned_addresses")) for nd in nodes],
            peer_count=[len(nd.rpc("get_peers")) for nd in nodes],
        )
    finally:
        finalize()
