"""List scenarios or run one three-node Devnet case by ID."""
import argparse
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def cases():
    # Tuple order is receiver, first upstream, second upstream.
    mixed = ('AAB', 'BBA', 'ABA', 'BAB')
    controls = ('AAA', 'BBB')
    rows = []
    for mode in ('clean', 'crash'):
        for rx in 'AB':
            for drop in 'AB':
                rows.append((rx+'AB', drop, mode))
    for slots in controls:
        rows.append((slots, slots[0], 'clean'))
    for drop in 'AB':
        for index, slots in enumerate(mixed):
            rows.append((slots, drop, 'split-crash' if index < 2 else 'split-header-crash'))
    # Vary the first header source and the overlap window. Header arrival is measured.
    for mode in ('live', 'idle'):
        for slots, lead in zip(mixed, ('short', 'short', 'long', 'long')):
            rows.append((slots, 'B', mode+'-'+lead))
        for lead in ('short', 'long'):
            for slots in controls:
                rows.append((slots, 'B', mode+'-'+lead))
        if mode == 'idle':
            rows.append(('AAA', 'B', 'idle-short'))
        rows.extend([('AAA', 'B', mode+'-short --early'),
                     ('AAB', 'B', mode+'-long'), ('BBA', 'B', mode+'-long')])
    by_id = {f'M{i:02d}': row for i, row in enumerate(rows, 1)}
    for i, slots in enumerate(mixed+controls, 1):
        by_id[f'F{i:02d}'] = (slots, None, 'fork')
    return by_id


def command(row, port):
    slots, drop, mode = row
    if mode == 'fork':
        return ['fork.py', *slots, str(port)]
    flags = [] if mode == 'clean' else ('--'+mode).split()
    return ['multi.py', *slots, drop, str(port), *flags]


def main():
    rows = cases()
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('case', type=str.upper, nargs='?', choices=rows)
    cli.add_argument('--port', type=int, help='first of six consecutive loopback ports')
    cli.add_argument('--run', action='store_true', help='start this scenario')
    options = cli.parse_args()
    if not options.case and (options.run or options.port is not None):
        cli.error('select one case ID first')
    if options.port is not None and not 40100 <= options.port <= 41194:
        cli.error('base port must be in [40100,41194]')
    for index, (key, row) in enumerate(rows.items()):
        if options.case and options.case != key:
            continue
        port = options.port or (40100+index*10)
        cmd = ['-B', *command(row, port)]
        print(key, shlex.join(['python3', *cmd]), flush=True)
        if options.run:
            if not __debug__:
                cli.error('assertions must be enabled')
            sys.exit(subprocess.call([sys.executable, *cmd], cwd=ROOT))


if __name__ == '__main__':
    main()
