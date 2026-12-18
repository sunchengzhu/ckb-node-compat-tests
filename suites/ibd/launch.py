"""Run one local IBD case, list the matrix, or run the whole batch."""
import argparse
import os
from pathlib import Path
import shlex
import signal
import time
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
PAIRS = [('A', 'B'), ('B', 'A'), ('A', 'A'), ('B', 'B')]


def cases():
    for i, (source, sink) in enumerate(PAIRS):
        for j, mode in enumerate(('whitelist', 'ordinary')):
            index = 2 * i + j
            yield f'I{index+1:02d}', (source, sink, mode, str(30240 + 20*index), '410')


def main():
    matrix = dict(cases())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('case', nargs='?', type=str.upper, choices=matrix)
    parser.add_argument('--list', action='store_true')
    args = parser.parse_args()
    if not __debug__:
        parser.error('Run with assertions enabled.')
    if args.case:
        matrix = {args.case: matrix[args.case]}
    if args.list:
        for key, params in matrix.items():
            print(key, shlex.join(['python3', '-B', 'suites/ibd/ibd.py', *params]))
        return
    os.umask(0o077)
    for key, params in matrix.items():
        name = '-'.join(params[:4])
        if (ROOT / name).exists() or (ROOT / (params[3] + '.out')).exists():
            parser.error(f'{key} already has local output. Use a fresh checkout.')
    procs = {}
    try:
        for key, params in matrix.items():
            with (ROOT / (params[3] + '.out')).open('x') as out:
                procs[key] = subprocess.Popen(
                    [sys.executable, '-B', str(ROOT / 'ibd.py'), *params],
                    cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
            print('started', key, *params, flush=True)
            if key != next(reversed(matrix)):
                time.sleep(2)
        for key, process in procs.items():
            print(key, process.wait(), flush=True)
    except (KeyboardInterrupt, OSError):
        for process in procs.values():
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
        for process in procs.values():
            process.wait()
        raise
    if any(p.returncode for p in procs.values()):
        raise SystemExit('One or more cases failed. Inspect the per-port .out files.')


if __name__ == '__main__':
    main()
