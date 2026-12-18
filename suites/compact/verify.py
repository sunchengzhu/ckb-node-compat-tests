"""Inspect the local events and peer-specific logs of completed compact-block tests."""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent


def verify(directory):
    events = [json.loads(line) for line in (directory / 'results.jsonl').read_text().splitlines()]
    steps = {item['step']: item for item in events}
    node = {item['label']: item for item in events if item['step']=='start'}
    settings = steps['params']
    for label, role in zip('ABC', ['origin', 'receiver', 'alternate']):
        assert node[label]['slot'] == settings[role]
        assert node[label]['chain'] == 'ckb_dev'
    assert [item['returncode'] for item in events if item['step']=='stop'] == [0,0,0]
    start, res, final = steps['ready'], steps['restored'], steps['done']
    assert res['source'] == settings['alternate']
    assert res['tx'] == steps['requested']['tx'] == start['tx']
    assert steps['cut']['tip'] == steps['requested']['receiver_tip'] == start['previous_tip']
    assert res['target'] == steps['requested']['target'] == steps['requested']['alternate_tip'][1]
    assert len(final['follow']) == 3 and final['follow'][-1] == final['tip'][1]
    assert final['bans'] == [0,0,0] and all(x['block_hash']==final['tip'][1] for x in final['index'])
    logs = {k:(directory/f'{k}.log').read_text() for k in 'ABC'}
    topology = steps['triangle']
    assert topology['peers'] == dict(A=2,B=2,C=2)
    first, other = topology['first_sid'], topology['other_sid']
    for sid, label in ((first, 'A'), (other, 'C')):
        assert any(f'SessionOpen({sid},' in line and node[label]['id'] in line
                   for line in logs['B'].splitlines())
    a, b, c = [logs[k][start['mark'][k]:] for k in 'ABC']
    assert 'received msg GetBlockTransactions' in a
    assert f'received msg BlockTransactions from {first}' not in b
    assert f"block reconstruction failed, block hash: Byte32({res['target']}), missing: 1" in b
    assert settings['overlap'] == ('both_announced' in steps)
    one = b.index(f'received msg CompactBlock from {first}')
    two = b.index(f'received msg CompactBlock from {other}')
    cut = b.index(f'SessionClose({first},')
    assert one<two and one<cut and (two<cut) == settings['overlap']
    if res['repaired']:
        assert 'received msg GetBlockTransactions' in c
        got = b.index(f'received msg BlockTransactions from {other}')
        done = b.index(f"finish block reconstruction, block hash: Byte32({res['target']})")
        assert max(two,cut)<got<done
    assert res['repaired'] or res['full']
    return dict(case=directory.name, **settings, repaired=res['repaired'],
                full_block=res['full'], follow_blocks=len(final['follow']))


if __name__=='__main__':
    if not __debug__:
        sys.exit('assertions must be enabled')
    dirs = sorted(ROOT.glob('*-origin*-receiver*'))
    if not dirs:
        sys.exit('No local runs found. Run batch.py with --run first.')
    for d in dirs:
        print(json.dumps(verify(d)))
