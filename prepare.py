"""Stage the two CKB releases and generate local Devnet config templates."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

BASE = Path(__file__).resolve().parent / "devnet"
LOCK = "0x28e83a1277d48add8e72fadaa9248559e1b632bab2bd60b27955ebc4c03800a5"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("ckbA", "ckbB", "always_success"):
        parser.add_argument(name, type=Path)
    files = vars(parser.parse_args())
    os.umask(0o077)
    if not __debug__:
        raise SystemExit("Do not use Python -O for these tests.")
    for path in files.values():
        if not path.is_file():
            parser.error(f"Missing file: {path}")
    lock = hashlib.blake2b(files["always_success"].read_bytes(),digest_size=32,person=b"ckb-default-hash")
    if "0x" + lock.hexdigest() != LOCK:
        parser.error("Expected the CKB script/testdata/always_success test cell")
    if any((BASE / name).exists() for name in [*files, "sampleA", "sampleB", "SHA256SUMS"]):
        parser.error("Use a fresh working tree for a new pair of builds.")
    with tempfile.TemporaryDirectory(dir=BASE) as tmp:
        staging = Path(tmp)
        for name, path in files.items():
            shutil.copyfile(path, staging / name)
            (staging / name).chmod(0o700)
            assert digest(staging / name) == digest(path)
        for label, port, arg in [("A", 28614, "0x01"), ("B", 28624, "0x02")]:
            sample = staging / ("sample" + label)
            sample.mkdir()
            exe = staging / ("ckb" + label)
            subprocess.run([exe, "init", "--chain", "dev", "--log-to", "stdout",
                            "--rpc-port", str(port), "--p2p-port", str(port + 1),
                            "--ba-code-hash", LOCK, "--ba-arg", arg, "--ba-hash-type", "data",
                            "--genesis-message", "ckb-compat-dev"], cwd=sample, check=True)
            cfg = tomllib.loads((sample / "ckb.toml").read_text())
            assert cfg["rpc"]["listen_address"] == f"127.0.0.1:{port}"
            assert not cfg["network"]["bootnodes"]
            assert 'func = "Dummy"' in (sample / "specs/dev.toml").read_text()
        paths = [staging / name for name in files] + [BASE / "compat.py"]
        (staging / "SHA256SUMS").write_text("".join(f"{digest(p)}  {p.name}\n" for p in paths))
        for source in staging.iterdir():
            target = BASE / source.name
            if target.exists() or target.is_symlink():
                raise SystemExit(f"Refusing to overwrite {target}")
            source.rename(target)
    print("Local Devnet templates ready. No nodes started.")


if __name__ == "__main__":
    main()
