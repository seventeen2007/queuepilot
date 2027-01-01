"""Reproducible demo using the public CLI and a synthetic lease loss, no real data."""
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def demo():
    with tempfile.TemporaryDirectory(prefix='queuepilot-demo-') as folder:
        db=Path(folder)/'demo.sqlite'
        def cli(*args):
            proc=subprocess.run([sys.executable,'-m','queuepilot','--db',str(db),*args],cwd=ROOT,check=True,text=True,capture_output=True)
            return json.loads(proc.stdout)
        cli('init')
        first=cli('enqueue','sum','{"numbers":[12,8,10]}','--key','demo-totals')
        duplicate=cli('enqueue','sum','{"numbers":[12,8,10]}','--key','demo-totals')
        cli('enqueue','wordcount','{"text":"QueuePilot processes local jobs"}')
        cli('enqueue','sha256','{"text":"synthetic sample"}')
        cli('enqueue','uppercase','{"text":"ready for pickup"}')
        outcomes=cli('work','--worker','demo','--limit','10')
        assert not duplicate['created'] and duplicate['id']==first['id']
        assert outcomes['processed']==4
        report=cli('report')
        assert report['counts']['succeeded']==4
        print(json.dumps({'duplicate_prevented': not duplicate['created'], 'results':[{k:t[k] for k in ('kind','state','attempts','result')} for t in sorted(cli('list')['tasks'],key=lambda row:row['kind'])], 'report':report},indent=2,sort_keys=True))

if __name__=='__main__': demo()
