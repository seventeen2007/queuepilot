"""Command line interface: python -m queuepilot --db FILE COMMAND."""
import argparse
import json
import sqlite3
import sys
import time
from . import __version__
from .jobs import KINDS, run
from .store import Queue, Conflict


def parser():
    p = argparse.ArgumentParser(description='A local, durable SQLite task queue')
    p.add_argument('--db', default='queuepilot.sqlite3', help='local database file')
    p.add_argument('--version', action='version', version=__version__)
    sub = p.add_subparsers(dest='cmd', required=True)
    sub.add_parser('init', help='initialize the local database')
    q = sub.add_parser('enqueue', help='enqueue a bounded built-in job')
    q.add_argument('kind', choices=KINDS)
    q.add_argument('payload', help='JSON object')
    q.add_argument('--key')
    q.add_argument('--max-attempts', type=int, default=3)
    q.add_argument('--priority', type=int, default=0)
    q.add_argument('--delay', type=float, default=0)
    w = sub.add_parser('work', help='process ready jobs until none remain or the limit is reached')
    w.add_argument('--worker', default='local-worker')
    w.add_argument('--lease', type=float, default=30)
    w.add_argument('--limit', type=int, default=100)
    w.add_argument('--wait', type=float, default=0, help='idle wait seconds (0–60), stops on expiry')
    s = sub.add_parser('show', help='view task and event history')
    s.add_argument('id')
    l = sub.add_parser('list', help='list tasks (latest first)')
    l.add_argument('--state', choices=['pending','running','succeeded','dead'])
    l.add_argument('--limit', type=int, default=100)
    sub.add_parser('status', help='counts by state')
    sub.add_parser('report', help='queue counts and recent event summary')
    sub.add_parser('recover', help='recover expired running leases')
    r = sub.add_parser('requeue', help='reset a dead task for fresh retries')
    r.add_argument('id')
    return p


def handle(q, a):
    if a.cmd == 'init':
        return {'database':q.path,'status':'ready'}
    if a.cmd == 'enqueue':
        task_id, created = q.enqueue(a.kind, json.loads(a.payload),key=a.key,max_attempts=a.max_attempts,priority=a.priority,delay=a.delay)
        return {'id':task_id,'created':created}
    if a.cmd == 'work':
        if not 1<=a.limit<=1000 or not 0<=a.wait<=60 or not 0.1<=a.lease<=3600 or not a.worker.strip() or len(a.worker)>128:
            raise ValueError('invalid work bounds: limit 1–1000, wait 0–60, lease 0.1–3600, worker up to 128 characters')
        outcomes=[]
        idle_start=time.monotonic()
        while len(outcomes)<a.limit:
            task=q.claim(a.worker,lease=a.lease)
            if task is None:
                elapsed=time.monotonic()-idle_start
                if elapsed>=a.wait:
                    break
                time.sleep(min(0.1,a.wait-elapsed))
                continue
            try:
                result=run(task['kind'],task['payload'])
                q.complete(task['id'],task['lease_token'],result)
                state='succeeded'
            except Conflict:
                state='lease_lost'
            except Exception as exc:
                try:
                    state=q.fail(task['id'],task['lease_token'],f'{type(exc).__name__}: {exc}')
                except Conflict:
                    state='lease_lost'
            outcomes.append({'id':task['id'],'state':state,'attempt':task['attempts']})
            idle_start=time.monotonic()
        return {'processed':len(outcomes),'outcomes':outcomes}
    if a.cmd == 'show':
        task=q.get(a.id)
        if not task:
            raise ValueError('unknown task')
        return {'task':task,'events':q.events(a.id)}
    if a.cmd == 'list':
        return {'tasks':q.list(state=a.state,limit=a.limit)}
    if a.cmd == 'status':
        return q.report()
    if a.cmd == 'report':
        with q.tx():
            return {**q.report(),'event_counts':{r['action']:r['n'] for r in q.conn.execute('SELECT action,COUNT(*) AS n FROM events GROUP BY action')}}
    if a.cmd == 'recover':
        return {'recovered':q.recover()}
    if a.cmd == 'requeue':
        q.requeue(a.id)
        return {'id':a.id,'state':'pending'}
    raise ValueError('unknown command')


def main(argv=None):
    a=parser().parse_args(argv)
    try:
        with Queue(a.db) as q:
            result=handle(q,a)
        print(json.dumps(result,ensure_ascii=True,indent=2,sort_keys=True))
        return 0
    except (ValueError,sqlite3.Error,OSError,UnicodeError,RecursionError) as exc:
        print(f'queuepilot: {exc}',file=sys.stderr)
        return 2


if __name__=='__main__':
    raise SystemExit(main())
