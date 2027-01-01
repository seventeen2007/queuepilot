import concurrent.futures
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from queuepilot import jobs
from queuepilot.store import Queue, Conflict


class Clock:
    def __init__(self): self.now=1000.0
    def __call__(self): return self.now
    def tick(self,seconds): self.now+=seconds


class QueueTest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/'queue.sqlite'
        self.clock=Clock()
        self.q=Queue(self.path,clock=self.clock)
    def tearDown(self):
        self.q.close()
        self.tmp.cleanup()
    def add(self,**kwargs): return self.q.enqueue('sum',{'numbers':[2,3]},**kwargs)[0]
    def test_idempotency_and_conflict(self):
        id=self.add(key='abc')
        self.assertEqual(self.q.enqueue('sum',{'numbers':[2,3]},key='abc'),(id,False))
        with self.assertRaises(Conflict): self.q.enqueue('sum',{'numbers':[1]},key='abc')
        with self.assertRaises(Conflict): self.add(key='abc',max_attempts=4)
        self.assertEqual(self.q.report()['total'],1)
    def test_payload_validation(self):
        for kind,payload in [('shell',{}),('sum',{'numbers':[True]}),('sum',{'numbers':[float('nan')]}),('sum',{'numbers':[10**300]}),('sha256',{'text':'x'*65536}),('wordcount',{'text':3}),('uppercase',{'text':'a','extra':True})]:
            with self.subTest(kind=kind,payload=str(payload)[:100]):
                with self.assertRaises(ValueError): self.q.enqueue(kind,payload)
        self.assertEqual(self.q.report()['total'],0)
    def test_options_validation(self):
        for kwargs in ({'max_attempts':0},{'priority':101},{'delay':-1},{'key':' '},{'delay':float('nan')}):
            with self.assertRaises(ValueError): self.add(**kwargs)
    def test_priority_and_delay(self):
        first=self.add(priority=0); high=self.add(priority=5); later=self.add(priority=10,delay=10)
        self.assertEqual(self.q.claim('w')['id'],high)
        self.assertEqual(self.q.claim('w')['id'],first)
        self.assertIsNone(self.q.claim('w'))
        self.clock.tick(10)
        self.assertEqual(self.q.claim('w')['id'],later)
    def test_claim_success_and_history(self):
        id=self.add(); t=self.q.claim('w')
        self.assertEqual(t['attempts'],1)
        self.q.complete(id,t['lease_token'],{'total':5})
        self.assertEqual(self.q.get(id)['result'],{'total':5})
        self.assertEqual(self.q.get(id)['state'],'succeeded')
        self.assertNotIn('lease_token',self.q.get(id))
        self.assertEqual([x['action'] for x in self.q.events(id)],['enqueued','claimed','succeeded'])
    def test_retries_backoff_dead_and_requeue(self):
        id=self.add(max_attempts=2,key='k')
        t=self.q.claim('w'); self.assertEqual(self.q.fail(id,t['lease_token'],'oops'),'pending')
        self.assertIsNone(self.q.claim('w')); self.clock.tick(1)
        t=self.q.claim('w'); self.assertEqual(t['attempts'],2)
        self.assertEqual(self.q.fail(id,t['lease_token'],'again'),'dead')
        self.assertEqual(self.q.report()['counts']['dead'],1)
        self.q.requeue(id)
        self.assertEqual(self.q.claim('w')['attempts'],1)
        self.assertEqual(self.q.enqueue('sum',{'numbers':[2,3]},key='k',max_attempts=2),(id,False))
    def test_fencing_and_expiry(self):
        id=self.add(); old=self.q.claim('w',lease=1); self.clock.tick(1)
        with self.assertRaises(Conflict): self.q.complete(id,old['lease_token'],{})
        self.assertEqual(self.q.recover(),1)
        self.assertEqual(self.q.recover(),0)
        self.clock.tick(1); new=self.q.claim('w2')
        self.assertNotEqual(old['lease_token'],new['lease_token'])
        with self.assertRaises(Conflict): self.q.fail(id,old['lease_token'],'x')
        self.q.complete(id,new['lease_token'],{})
        self.assertEqual(self.q.get(id)['state'],'succeeded')
    def test_expired_final_attempt_dead(self):
        id=self.add(max_attempts=1); self.q.claim('w',lease=1); self.clock.tick(1)
        self.assertIsNone(self.q.claim('next'))
        self.assertEqual(self.q.get(id)['state'],'dead')
    def test_requeue_guard(self):
        id=self.add()
        with self.assertRaises(Conflict): self.q.requeue(id)
        with self.assertRaises(ValueError): self.q.requeue('unknown')
    def test_reopen_preserves_data(self):
        id=self.add(key='persistent'); self.q.close()
        self.q=Queue(self.path,clock=self.clock)
        self.assertEqual(self.q.get(id)['state'],'pending')
        self.assertEqual(self.q.enqueue('sum',{'numbers':[2,3]},key='persistent'),(id,False))
    def test_concurrent_claims(self):
        ids={self.add() for _ in range(16)}
        def consume(i):
            with Queue(self.path,clock=self.clock) as worker:
                seen=[]
                while (t:=worker.claim(f'w{i}')) is not None:
                    seen.append(t['id']); worker.complete(t['id'],t['lease_token'],{'done':True})
                return seen
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            groups=list(pool.map(consume,range(4)))
        allids=[id for group in groups for id in group]
        self.assertEqual(len(allids),len(ids)); self.assertEqual(set(allids),ids)
        self.assertEqual(self.q.report()['counts']['succeeded'],16)
    def test_concurrent_idempotency(self):
        def send(i):
            with Queue(self.path,clock=self.clock) as worker:
                return worker.enqueue('wordcount',{'text':'hello world'},key='unique')
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            rows=list(pool.map(send,range(8)))
        self.assertEqual(len({x[0] for x in rows}),1)
        self.assertEqual(sum(x[1] for x in rows),1)
    def test_wrong_token_does_not_change_task(self):
        id=self.add(); t=self.q.claim('w')
        with self.assertRaises(Conflict): self.q.complete(id,'wrong',{'a':1})
        self.assertEqual(self.q.get(id)['state'],'running')
        self.q.complete(id,t['lease_token'],{'a':1})
    def test_list_and_report(self):
        self.add(); self.add(); self.q.claim('worker')
        self.assertEqual(len(self.q.list(state='pending')),1)
        self.assertEqual(len(self.q.list(limit=1)),1)
        self.assertEqual(self.q.report()['counts']['running'],1)
    def test_job_outputs(self):
        self.assertEqual(jobs.run('sum',{'numbers':[1,2,3]}),{'total':6,'count':3})
        self.assertEqual(jobs.run('uppercase',{'text':'hello'}),{'text':'HELLO'})
        self.assertEqual(jobs.run('wordcount',{'text':'a b\tc'}),{'words':3,'characters':5})
        self.assertEqual(jobs.run('sha256',{'text':'abc'})['sha256'],'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')


class CLITest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.db=Path(self.tmp.name)/'test.sqlite'
    def tearDown(self): self.tmp.cleanup()
    def call(self,*args,code=0):
        result=subprocess.run([sys.executable,'-m','queuepilot','--db',str(self.db),*args],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,code,result.stderr)
        return json.loads(result.stdout) if code==0 else result.stderr
    def test_real_cli_lifecycle(self):
        self.call('init')
        task=self.call('enqueue','sum','{"numbers":[1,4]}','--key','demo')
        self.assertFalse(self.call('enqueue','sum','{"numbers":[1,4]}','--key','demo')['created'])
        self.assertEqual(self.call('work','--limit','1')['processed'],1)
        self.assertEqual(self.call('show',task['id'])['task']['result'],{'total':5,'count':2})
        self.assertEqual(self.call('status')['counts']['succeeded'],1)
        self.assertEqual(self.call('report')['event_counts']['succeeded'],1)
        self.assertEqual(len(self.call('list','--state','succeeded')['tasks']),1)
        self.assertEqual(self.call('recover')['recovered'],0)
    def test_crashed_process_lease_recovery_and_requeue_cli(self):
        task=self.call('enqueue','sum','{"numbers":[5]}','--max-attempts','1')
        code='import os,sys; from queuepilot.store import Queue; q=Queue(sys.argv[1]); assert q.claim("crashed",lease=0.1); os._exit(0)'
        subprocess.run([sys.executable,'-c',code,str(self.db)],check=True,timeout=15)
        time.sleep(0.16)
        self.assertEqual(self.call('recover')['recovered'],1)
        self.assertEqual(self.call('show',task['id'])['task']['state'],'dead')
        self.assertEqual(self.call('requeue',task['id'])['state'],'pending')
        self.assertEqual(self.call('work')['processed'],1)
        history=self.call('show',task['id'])
        self.assertEqual(history['task']['state'],'succeeded')
        self.assertEqual([event['action'] for event in history['events']],['enqueued','claimed','lease_expired','requeued','claimed','succeeded'])
    def test_independent_cli_workers(self):
        for i in range(8): self.call('enqueue','uppercase',json.dumps({'text':str(i)}))
        cmd=[sys.executable,'-m','queuepilot','--db',str(self.db),'work']
        processes=[subprocess.Popen(cmd+['--worker',str(i)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for i in range(3)]
        completed=[]
        for proc in processes:
            stdout,stderr=proc.communicate(timeout=15)
            self.assertEqual(proc.returncode,0,stderr)
            completed.extend(x['id'] for x in json.loads(stdout)['outcomes'])
        self.assertEqual(len(completed),8)
        self.assertEqual(len(set(completed)),8)
        self.assertEqual(self.call('status')['counts']['succeeded'],8)
    def test_cli_rejects_bad_args(self):
        self.call('enqueue','sum','not-json',code=2)
        self.call('enqueue','sum','{"numbers":[false]}',code=2)
        self.call('work','--limit','1001',code=2)
        self.call('show','nonexistent',code=2)
        self.assertEqual(self.call('status')['total'],0)

if __name__=='__main__': unittest.main()
