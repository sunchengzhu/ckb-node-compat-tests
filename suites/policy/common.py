#!/usr/bin/env python3
"""Real isolated CKB Devnet round, using only two local loopback nodes, no private keys."""
from pathlib import Path
import json, subprocess, signal, time, os, urllib.request, datetime, hashlib, socket, traceback, re, shutil
import sys, tomllib

here = Path(__file__).resolve().parent
base = here.parents[1] / "devnet"
if not __debug__:
    raise RuntimeError("Assertions must be enabled")
if len(sys.argv) != 5 or sys.argv[1] not in ("alert", "fee"):
    raise SystemExit("Usage: other.py {alert,fee} FIRST_BINARY SECOND_BINARY PORT")
kind, va, vb, port = sys.argv[1:]
port = int(port)
interval = {"fee": 4, "alert": 3}[kind]
assert va in ["A", "B"] and vb in ["A", "B"] and 38000 <= port <= 49000

os.environ.update(RAYON_NUM_THREADS="2", TOKIO_WORKER_THREADS="2")

run = here / (
    "run-" + kind + "-" + va + "-" + vb + "-" + datetime.datetime.now().strftime("%H%M%S%f")
)
run.mkdir(mode=0o700)
shutil.copy2(__file__, run / "test.py")
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def emit(step, **details):
    row = dict(
        time=datetime.datetime.now().astimezone().isoformat(timespec="milliseconds"),
        step=step,
        **details,
    )
    print(json.dumps(row), flush=True)
    with (run / "results.jsonl").open("a") as stream:
        print(json.dumps(row), file=stream)


def wait(description, predicate, timeout=16):
    start = time.monotonic()
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() > start + timeout:
            raise TimeoutError(description)
        time.sleep(0.07)


def digest(data):
    return "0x" + hashlib.blake2b(data, digest_size=32, person=b"ckb-default-hash").hexdigest()


code = (base / "always_success").read_bytes()
code_hash = digest(code)
assert code, "Missing always_success binary"
lock = dict(code_hash=code_hash, hash_type="data", args="0x434b42")
spec = (
    (base / "sampleA/specs/dev.toml")
    .read_text()
    .replace("timestamp = 0", f"timestamp = {int(time.time()-300)*1000}")
)
spec = spec.replace(
    "[genesis.system_cells_lock]",
    '[[genesis.system_cells]]\nfile = { file = "'
    + str(base / "always_success")
    + '" }\ncreate_type_id = false\ncapacity = 100000000000\n\n[genesis.system_cells_lock]',
)
spec = spec.replace(
    "[params]\n",
    "".join(
        f'[[genesis.issued_cells]]\ncapacity = {(1000+i)*10**8}\nlock.code_hash = "{code_hash}"\nlock.hash_type = "data"\nlock.args = "0x434b42"\n\n'
        for i in range(80)
    )
    + "[params]\n",
)
assert 'func = "Dummy"' in spec


class Node:
    def __init__(self, label, port, peer=None):
        self.label = label
        self.port = port
        self.version = va if label == "A" else vb
        self.path = run / label
        self.log = run / (label + ".log")
        self.bin = base / ("ckb" + self.version)
        self.proc = None
        self.id = None
        (self.path / "specs").mkdir(parents=True)
        sample = base / ("sample" + self.version)
        config = (sample / "ckb.toml").read_text()
        old = 28614 if self.version == "A" else 28624
        config = config.replace(str(old), str(port)).replace(str(old + 1), str(port + 1))
        config = config.replace("max_outbound_peers = 8", "max_outbound_peers = 0").replace(
            '"Discovery", ', ""
        )
        if kind == "fee" and label == "B":
            config = config.replace("min_fee_rate = 1_000", "min_fee_rate = 10_000").replace(
                "min_rbf_rate = 1_500", "min_rbf_rate = 15_000"
            )
        config = (
            config.replace("0.0.0.0", "127.0.0.1")
            .replace(
                'filter = "info"',
                'filter = "info,ckb_relay=trace,ckb_sync=debug,ckb_network=debug"',
            )
            .replace("color = true", "color = false")
        )
        config = config.replace("modules = [", 'modules = ["IntegrationTest", "Indexer", ')
        config = config.replace(
            "connect_outbound_interval_secs = 15", f"connect_outbound_interval_secs = {interval}"
        )
        config = config.replace("bootnodes = []", "bootnodes = []\ndns_seeds = []")
        if peer:
            config = config.replace(
                "[network]",
                f'[network]\nwhitelist_only = true\nwhitelist_peers = ["/ip4/127.0.0.1/tcp/{peer.port+1}/p2p/{peer.id}"]',
                1,
            )
        assert (
            f'listen_address = "127.0.0.1:{port}"' in config
            and f'listen_addresses = ["/ip4/127.0.0.1/tcp/{port+1}"]' in config
        )
        self.alert_enabled = "Alert" in tomllib.loads(config)["network"].get(
            "support_protocols", []
        )
        if kind == "alert" and self.alert_enabled:
            config = add_alert(config)
        nw = tomllib.loads(config)["network"]
        assert (
            nw["bootnodes"] == nw["dns_seeds"] == []
            and nw["max_outbound_peers"] == 0
            and nw["connect_outbound_interval_secs"] == interval
        )
        assert nw["listen_addresses"] == [f"/ip4/127.0.0.1/tcp/{port+1}"]
        assert tomllib.loads(config)["rpc"]["listen_address"] == f"127.0.0.1:{port}"
        if peer:
            assert nw["whitelist_only"] and len(nw["whitelist_peers"]) == 1
        (self.path / "ckb.toml").write_text(config)
        (self.path / "specs/dev.toml").write_text(spec)
        shutil.copy2(sample / "default.db-options", self.path / "default.db-options")

    def rpc(self, method, *params):
        assert self.proc and self.proc.poll() is None, (self.label, "not alive")
        assert self.port in (port, port + 4, port + 8)
        data = json.dumps(dict(id=1, jsonrpc="2.0", method=method, params=params)).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}", data, {"Content-Type": "application/json"}
        )
        with opener.open(req, timeout=6) as f:
            r = json.load(f)
        if "error" in r:
            raise RuntimeError((self.label, method, r["error"]))
        return r["result"]

    def tip(self):
        h = self.rpc("get_tip_header")
        return [int(h["number"], 16), h["hash"]]

    def start(self):
        for port in (self.port, self.port + 1):
            with socket.socket() as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind(("127.0.0.1", port))

        def p2p_ready():
            try:
                with socket.socket() as s:
                    s.bind(("127.0.0.1", self.port + 1))
                return True
            except OSError:
                return False

        if not p2p_ready():
            emit("macOS p2p TIME_WAIT", port=self.port + 1)
            wait("P2P port free", p2p_ready, 95)
        with self.log.open("a") as f:
            self.proc = subprocess.Popen(
                [str(self.bin), "run", "--ba-advanced"],
                cwd=self.path,
                stdout=f,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

        def ready():
            if self.proc.poll() is not None:
                raise RuntimeError((self.label, self.log.read_text()[-1300:]))
            try:
                return self.rpc("local_node_info")
            except OSError:
                return False

        info = wait("startup " + self.label, ready)
        assert self.id in [None, info["node_id"]]
        self.id = info["node_id"]
        chain = self.rpc("get_blockchain_info")["chain"]
        assert chain == "ckb_dev", chain
        assert not self.rpc("sync_state")["ibd"]
        emit(
            "start",
            label=self.label,
            pid=self.proc.pid,
            version=info["version"],
            chain=chain,
            tip=self.tip(),
            binary=self.version,
        )

    def stop(self):
        if self.proc is None or self.proc.poll() is not None:
            return
        self.proc.send_signal(signal.SIGINT)
        code = self.proc.wait(timeout=20)
        emit("stop", label=self.label, pid=self.proc.pid, returncode=code)

    def mine(self, n=1):
        hashes = []
        for i in range(n):
            original = self.tip()
            wait("pool at tip", lambda: self.rpc("tx_pool_info")["tip_hash"] == original[1])
            h = self.rpc("generate_block")
            assert self.tip() == [original[0] + 1, h]
            hashes.append(h)
        return hashes

    def gate(self, h):
        return wait("catch up on " + self.label + " to " + h, lambda: self.tip()[1] == h, 25)

    def status(self, h):
        result = self.rpc("get_transaction", h)
        return result["tx_status"]["status"] if result else "unknown"

    def pool(self):
        r = self.rpc("get_raw_tx_pool")
        return set(r["pending"] + r["proposed"])

    def send(self, tx):
        return self.rpc("send_transaction", tx, "passthrough")


def join():
    def both():
        for p, q in [(a, b), (b, a)]:
            peers = p.rpc("get_peers")
            assert len(peers) <= 1 and all(x["node_id"] == q.id for x in peers)
            if not peers or not {"0x64", "0x65"} <= {x["id"] for x in peers[0]["protocols"]}:
                return False
        return True

    wait("single-peer both directions", both, 24)
    emit(
        "connected",
        A_outbound=a.rpc("get_peers")[0]["is_outbound"],
        B_outbound=b.rpc("get_peers")[0]["is_outbound"],
        active_protocols={x["id"]: x["version"] for x in a.rpc("get_peers")[0]["protocols"]},
    )


def tx(i, fee=50000, parent=None):
    out, value = issued[i] if parent is None else parent
    return dict(
        version="0x0",
        inputs=[dict(previous_output=out, since="0x0")],
        cell_deps=[dep],
        header_deps=[],
        outputs=[dict(capacity=hex(value - fee), lock=lock, type=None)],
        outputs_data=["0x"],
        witnesses=["0x"],
    )


def mine_follow(p, q, count):
    for _ in range(count):
        h = p.mine()[0]
        q.gate(h)
    return p.tip()


def confirm(p, q, ids):
    assert set(ids) <= p.pool() and set(ids) <= q.pool()
    for i in range(8):
        mine_follow(p, q, 1)
        if all(p.status(h) == q.status(h) == "committed" for h in ids):
            return p.tip()
    raise AssertionError((p.tip(), p.pool(), q.pool()))


def peers():
    join()
    assert b.rpc("get_peers")[0]["is_outbound"] and not a.rpc("get_peers")[0]["is_outbound"]


def split():
    start = time.monotonic()
    b.rpc("remove_node", a.id)
    wait("no peers", lambda: not a.rpc("get_peers") and not b.rpc("get_peers"))
    return start


def index(p):
    tip = p.tip()

    def same():
        idx = p.rpc("get_indexer_tip")
        return (
            idx
            if idx and idx["block_hash"] == tip[1] and int(idx["block_number"], 16) == tip[0]
            else False
        )

    return wait("same index: " + p.label, same, 12)


def setup():
    global a, b, issued, dep
    emit("case", mode=kind, A=va, B=vb, port=port, window=0.0, redial=interval)
    a = Node("A", port)
    a.start()
    b = Node("B", port + 4, a)
    b.start()
    peers()
    g = a.rpc("get_block_by_number", "0x0")
    assert g["header"]["hash"] == b.rpc("get_block_hash", "0x0")
    issued = []
    dep = None
    for t in g["transactions"]:
        for j, (data, out) in enumerate(zip(t["outputs_data"], t["outputs"])):
            op = {"tx_hash": t["hash"], "index": hex(j)}
            if data == "0x" + code.hex():
                dep = {"out_point": op, "dep_type": "code"}
            if out["lock"] == lock:
                issued.append((op, int(out["capacity"], 16)))
    assert dep and len(issued) == 80
    mine_follow(a, b, 5)
