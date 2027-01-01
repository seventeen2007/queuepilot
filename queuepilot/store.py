"""Durable local queue with transactional claims and fencing tokens."""
import contextlib
import json
import sqlite3
import time
import uuid
from pathlib import Path
from .jobs import canonical, validate

SCHEMA = '''
CREATE TABLE IF NOT EXISTS tasks (
 id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
 idem_key TEXT UNIQUE, state TEXT NOT NULL CHECK(state IN ('pending','running','succeeded','dead')),
 attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 priority INTEGER NOT NULL, available_at REAL NOT NULL, created_at REAL NOT NULL,
 updated_at REAL NOT NULL, lease_until REAL, lease_token TEXT, worker TEXT,
 result TEXT, last_error TEXT
);
CREATE INDEX IF NOT EXISTS tasks_ready ON tasks(state, available_at, priority, created_at);
CREATE INDEX IF NOT EXISTS tasks_lease ON tasks(state, lease_until);
CREATE TABLE IF NOT EXISTS events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL REFERENCES tasks(id),
 at REAL NOT NULL, action TEXT NOT NULL, detail TEXT
);
CREATE INDEX IF NOT EXISTS events_task ON events(task_id,id);
'''


class Conflict(ValueError):
    pass


class Queue:
    def __init__(self, path, *, clock=time.time):
        if str(path) == ':memory:':
            raise ValueError('database must be a file')
        self.path = str(Path(path))
        self.clock = clock
        self.conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute('PRAGMA foreign_keys=ON')
        self.conn.execute('PRAGMA journal_mode=WAL')
        self.conn.execute('PRAGMA synchronous=FULL')
        self.conn.executescript(SCHEMA)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self.conn.close()

    @contextlib.contextmanager
    def tx(self):
        self.conn.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.conn.execute('COMMIT')
        except BaseException:
            if self.conn.in_transaction:
                self.conn.execute('ROLLBACK')
            raise

    def event(self, task_id, now, action, detail=None):
        self.conn.execute('INSERT INTO events(task_id,at,action,detail) VALUES (?,?,?,?)',
                          (task_id, now, action, detail))

    @staticmethod
    def backoff(attempt):
        return min(300, 2 ** min(attempt - 1, 9))

    def enqueue(self, kind, payload, *, key=None, max_attempts=3, priority=0, delay=0):
        data = validate(kind, payload)
        if key is not None and (not isinstance(key, str) or not key.strip() or len(key)>128):
            raise ValueError('idempotency key must be 1–128 nonblank characters')
        if type(max_attempts) is not int or not 1 <= max_attempts <= 20:
            raise ValueError('max_attempts must be an integer from 1 to 20')
        if type(priority) is not int or not -100 <= priority <= 100:
            raise ValueError('priority must be an integer from -100 to 100')
        if type(delay) not in (float,int) or not 0 <= delay <= 86400:
            raise ValueError('delay must be between 0 and 86400 seconds')
        now = self.clock()
        with self.tx():
            if key is not None:
                old = self.conn.execute('SELECT * FROM tasks WHERE idem_key=?', (key,)).fetchone()
                if old:
                    if (old['kind'],old['payload'],old['max_attempts'], old['priority']) != (kind,data,max_attempts,priority):
                        raise Conflict('idempotency key already assigned to a different job/configuration')
                    return old['id'], False
            task_id = uuid.uuid4().hex
            self.conn.execute('''INSERT INTO tasks(id,kind,payload,idem_key,state,max_attempts,priority,available_at,created_at,updated_at)
                              VALUES(?,?,?,?,'pending',?,?,?,?,?)''',
                              (task_id,kind,data,key,max_attempts,priority,now+delay,now,now))
            self.event(task_id,now,'enqueued')
        return task_id, True

    def _recover(self, now):
        expired = self.conn.execute("SELECT * FROM tasks WHERE state='running' AND lease_until<=?", (now,)).fetchall()
        for row in expired:
            state = 'dead' if row['attempts'] >= row['max_attempts'] else 'pending'
            ready = now if state == 'dead' else now+self.backoff(row['attempts'])
            self.conn.execute('''UPDATE tasks SET state=?,available_at=?,updated_at=?,lease_until=NULL,lease_token=NULL,
                              worker=NULL,last_error='lease expired' WHERE id=?''',(state,ready,now,row['id']))
            self.event(row['id'],now,'lease_expired',state)
        return len(expired)

    def recover(self):
        with self.tx():
            return self._recover(self.clock())

    def claim(self, worker, *, lease=30):
        if not isinstance(worker,str) or not worker.strip() or len(worker)>128:
            raise ValueError('worker name must be 1–128 characters')
        if type(lease) not in (int,float) or not 0.1<=lease<=3600:
            raise ValueError('lease must be 0.1–3600 seconds')
        with self.tx():
            now = self.clock()
            self._recover(now)
            row = self.conn.execute("""SELECT id FROM tasks WHERE state='pending' AND available_at<=? AND attempts<max_attempts
                                      ORDER BY priority DESC, available_at, created_at,id LIMIT 1""",(now,)).fetchone()
            if not row:
                return None
            token = uuid.uuid4().hex
            self.conn.execute("""UPDATE tasks SET state='running', attempts=attempts+1,lease_until=?,lease_token=?,worker=?,updated_at=?
                              WHERE id=?""",(now+lease, token, worker,now,row['id']))
            self.event(row['id'],now,'claimed',worker)
            return self.get(row['id'], include_token=True)

    def _leased(self, task_id, token, now):
        row = self.conn.execute("SELECT * FROM tasks WHERE id=? AND state='running' AND lease_token=? AND lease_until>?",(task_id,token,now)).fetchone()
        if row is None:
            raise Conflict('task is not owned by an unexpired lease')
        return row

    def complete(self, task_id, token, result):
        data = canonical(result, max_bytes=256 * 1024)
        with self.tx():
            now = self.clock()
            self._leased(task_id,token,now)
            self.conn.execute("""UPDATE tasks SET state='succeeded',result=?,last_error=NULL,lease_until=NULL,lease_token=NULL,
                              worker=NULL,updated_at=? WHERE id=?""",(data,now,task_id))
            self.event(task_id,now,'succeeded')

    def fail(self, task_id, token, error):
        if not isinstance(error,str):
            raise ValueError('error must be text')
        error = error[:1000]
        with self.tx():
            now = self.clock()
            row = self._leased(task_id,token,now)
            state = 'dead' if row['attempts']>=row['max_attempts'] else 'pending'
            ready = now if state=='dead' else now+self.backoff(row['attempts'])
            self.conn.execute('''UPDATE tasks SET state=?,available_at=?,updated_at=?,lease_until=NULL,lease_token=NULL,
                              worker=NULL,last_error=? WHERE id=?''',(state,ready,now,error,task_id))
            self.event(task_id,now,'failed',state+': '+error)
            return state

    def requeue(self, task_id):
        with self.tx():
            now = self.clock()
            row = self.conn.execute('SELECT state FROM tasks WHERE id=?',(task_id,)).fetchone()
            if not row:
                raise ValueError('unknown task')
            if row['state'] != 'dead':
                raise Conflict('only dead tasks may be requeued')
            self.conn.execute("UPDATE tasks SET state='pending',attempts=0,available_at=?,updated_at=?,last_error=NULL WHERE id=?",(now,now,task_id))
            self.event(task_id,now,'requeued')

    @staticmethod
    def _decode(row, include_token=False):
        if row is None:
            return None
        data = dict(row)
        data['payload'] = json.loads(data['payload'])
        data['result'] = json.loads(data['result']) if data['result'] is not None else None
        if not include_token:
            data.pop('lease_token',None)
        return data

    def get(self, task_id, *, include_token=False):
        return self._decode(self.conn.execute('SELECT * FROM tasks WHERE id=?',(task_id,)).fetchone(),include_token)

    def events(self, task_id):
        return [dict(row) for row in self.conn.execute('SELECT id,at,action,detail FROM events WHERE task_id=? ORDER BY id',(task_id,))]

    def list(self, *, state=None, limit=100):
        if state not in (None,'pending','running','succeeded','dead'):
            raise ValueError('invalid state')
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError('limit must be 1–1000')
        if state:
            rows = self.conn.execute('SELECT * FROM tasks WHERE state=? ORDER BY created_at DESC,id LIMIT ?',(state,limit))
        else:
            rows = self.conn.execute('SELECT * FROM tasks ORDER BY created_at DESC,id LIMIT ?',(limit,))
        return [self._decode(row) for row in rows]

    def report(self):
        totals = dict.fromkeys(('pending','running','succeeded','dead'),0)
        for row in self.conn.execute('SELECT state,COUNT(*) AS n FROM tasks GROUP BY state'):
            totals[row['state']] = row['n']
        return {'counts':totals,'total':sum(totals.values())}
