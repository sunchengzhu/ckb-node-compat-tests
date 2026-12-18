"""List compact-block scenarios. Start local nodes only with --run."""
import argparse
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def cases():
    return {f'K{i:02d}': row for i, row in enumerate(
        ((rx, first, alternate, timing)
         for pairs in (('AB','BA'), ('AA','BB'))
         for timing in ('after', 'overlap')
         for rx in ('A','B')
         for first, alternate in pairs
         if first != alternate or first == rx), 1)}


def main():
    scenarios = cases()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('case', nargs='?', choices=[*scenarios, 'ALL'], type=str.upper)
    parser.add_argument('--run', action='store_true')
    parser.add_argument('--port', type=int)
    args = parser.parse_args()
    if args.run and not args.case:
        parser.error('provide a case ID or ALL')
    if args.port is not None and (not 45000 <= args.port <= 47000 or args.case not in scenarios):
        parser.error('choose one case and a base port in [45000,47000]')
    if not __debug__:
        parser.error('assertions must be enabled')
    for index, (key, (rx, first, alt, mode)) in enumerate(scenarios.items()):
        if args.case not in (None, key, 'ALL'):
            continue
        start = args.port or (45100+index*10)
        cmd = ['-B','compact.py',rx,str(start),first,alt,mode]
        print(key, shlex.join(['python3', *cmd]), flush=True)
        if args.run:
            subprocess.run([sys.executable, *cmd], check=True, cwd=ROOT)


if __name__ == '__main__':
    main()
