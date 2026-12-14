import concurrent.futures
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

from gateway import GatewayError
from native_dispatch import NativeDispatcher
from outbound import envelope


def control(session='one', sequence=1, bridge=None):
    frame={'protocol':'DOT_SESSION_V4','session':session,'generation':'generation-'+session,'sequence':sequence,
           'input_digest':'digest-'+session+'-'+str(sequence),'action':'create_pair',
           'worker_id':None,'reviewer_id':None,'messages_delta':[{'role':'user','content':'PRIVATE-'+session}],
           'request_instructions':'Return plain text.' if bridge is None else 'Return {"bridge_id":"'+bridge+'"}',
           'audit_due':False,'audit_id':'audit-'+session}
    return 'original routing policy\n'+json.dumps(frame)


class Parent:
    """Native-control fixture, never evidence of actual upstream child creation."""
    def __init__(self):
        self.deliveries={}
        self.calls=[]
        self.collects=0
        self.pending_polls=0
        self.crossed=False
        self.lost_ack=False
        self.stale_polls=0

    def ask_tracked_until(self,text,track,deadline):
        value=envelope(text)
        if value['protocol']=='DOT_SESSION_ASYNC_DISPATCH_V1':
            key=value['job_id'];self.calls.append(('dispatch',key))
            if key not in self.deliveries:self.deliveries[key]=value
            if self.lost_ack:
                self.lost_ack=False
                raise GatewayError(504,'dot_timeout','Acknowledgement not yet received.')
            return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'dispatch','job_id':key,'status':'accepted',
                               'worker_id':value.get('worker_id') or '/root/worker-'+key,'reviewer_id':value.get('reviewer_id') or '/root/reviewer-'+key,'reason':'',
                               'worker_delivery':{'tool':'followup_task','target':value.get('worker_id'),'accepted':True}})
        self.collects+=1;self.calls.append(('collect',len(value['jobs'])))
        rows=[]
        for job in value['jobs']:
            key=job['job_id'];source=self.deliveries[key]
            bridge='0'*32 if self.collects<=self.stale_polls else job['bridge_id']
            reply=json.dumps({'bridge_id':bridge,'content':'private-'+key,'tool_calls':[]}) if job['bridge_id'] else 'private-'+key
            rows.append({**job,'worker_id':'/root/wrong' if self.crossed else job['worker_id'],
                         'status':'pending' if self.collects<=self.pending_polls else 'completed','reply':reply,
                         'review_status':'audit_skipped','review_reply':'','audit_receipt':None})
        return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'collect','results':rows})


class NativeDispatchTests(unittest.TestCase):
    def test_model_ack_survives_dispatch_collection_and_continuation(self):
        from direct import Direct
        from dot_sessions import DotSessions
        from test_dot_sessions import request, response
        class ModelParent(Parent):
            def ask_tracked_until(self, text, track, deadline):
                reply = json.loads(super().ask_tracked_until(text, track, deadline))
                if reply['action'] == 'dispatch':
                    reply['native_model'] = envelope(text)['native_model']
                return json.dumps(reply)
        for model in ('gpt-6.3-astra', 'gpt-6.2-astra'):
            parent, backend = ModelParent(), Direct(None, None, 'fixture')
            backend.native_dispatcher = self.setup_dispatcher(parent)
            store = DotSessions(':memory:', native_model=model)
            self.addCleanup(store.close)
            messages = []
            for text in ('demo', 'continue'):
                messages.append({'role':'user','content':text})
                req = request(messages)
                run = store.begin('session', req)
                answer = run.ask(backend, req.text, lambda _:None, time.monotonic()+3)
                run.commit(response(answer))
                messages.append({'role':'assistant','content':answer})
            self.assertEqual([f['native_model'] for f in parent.deliveries.values()], [model, model])
            self.assertEqual([f['action'] for f in parent.deliveries.values()], ['create_pair','append'])

    def test_missing_or_conflicting_model_receipt_is_blocked_without_retry(self):
        class WrongModel(Parent):
            def ask_tracked_until(self, text, track, deadline):
                result = json.loads(super().ask_tracked_until(text, track, deadline))
                if result['action'] == 'dispatch':
                    result['native_model'] = 'gpt-6.2-astra'
                return json.dumps(result)
        for parent in (Parent(), WrongModel()):
            dispatcher = self.setup_dispatcher(parent)
            frame = dict(envelope(control()), native_model='gpt-6.3-astra')
            for _ in range(2):
                with self.assertRaises(GatewayError) as caught:
                    dispatcher.submit(json.dumps(frame), lambda _:None, time.monotonic()+3)
                self.assertEqual(caught.exception.code, 'native_model_unverified')
            self.assertEqual(len(parent.calls), 1)
            self.assertEqual(dispatcher.snapshot()['unverified'], 1)

    def test_missing_recovery_receipt_never_creates_a_new_job(self):
        parent = Parent()
        dispatcher = self.setup_dispatcher(parent)
        frame = dict(envelope(control()), resume_only=True)
        with self.assertRaises(GatewayError) as caught:
            dispatcher.submit(json.dumps(frame), lambda _:None, time.monotonic()+3)
        self.assertEqual(caught.exception.code, 'native_async_receipt_missing')
        self.assertEqual(parent.calls, [])

    def test_verified_model_survives_restart_before_collection(self):
        parent = Parent()
        ask = parent.ask_tracked_until
        def reply(text, track, deadline):
            result = json.loads(ask(text, track, deadline))
            if result['action'] == 'dispatch':
                result['native_model'] = 'gpt-6.3-astra'
            return json.dumps(result)
        parent.ask_tracked_until = reply
        raw = json.dumps(dict(envelope(control()), native_model='gpt-6.3-astra'))
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'queue.sqlite3'
            dispatcher = NativeDispatcher(parent, path, poll_interval=.01)
            def fail_collect(jobs):
                raise GatewayError(504, 'dot_timeout', 'Simulated interrupted collection.')
            dispatcher._collect = fail_collect
            try:
                with self.assertRaises(GatewayError):
                    dispatcher.submit(raw, lambda _:None, time.monotonic()+3)
            finally:
                dispatcher.close()
            recovered = NativeDispatcher(parent, path, poll_interval=.01)
            try:
                result, _ = recovered.submit(raw, lambda _:None, time.monotonic()+3)
                self.assertEqual(json.loads(result)['native_model'], 'gpt-6.3-astra')
                self.assertEqual(sum(c[0]=='dispatch' for c in parent.calls), 1)
            finally:
                recovered.close()

    def setup_dispatcher(self,parent,db=':memory:',capacity=3):
        d=NativeDispatcher(parent,db,max_pairs=capacity,poll_interval=.01)
        self.addCleanup(d.close)
        return d

    def test_five_jobs_acknowledge_three_native_pairs_before_batched_collection(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        gate=threading.Barrier(5)
        def run(i):
            gate.wait(2)
            reply,bridge=d.submit(control(str(i)),lambda _:None,time.monotonic()+5)
            return json.loads(reply)
        with concurrent.futures.ThreadPoolExecutor(5) as pool:
            results=list(pool.map(run,range(5)))
        self.assertEqual([r['session'] for r in results],list(map(str,range(5))))
        self.assertEqual(len(parent.deliveries),5)
        self.assertEqual(len({r['worker_id'] for r in results}),5)
        self.assertEqual(parent.calls[:3],[('dispatch',k) for k in list(parent.deliveries)[:3]])
        self.assertEqual(parent.calls[3],('collect',3))
        self.assertEqual(sum(c[1] for c in parent.calls if c[0]=='collect'),5)

    def test_deferred_schemas_preserve_messages_and_report_only_delivered_names(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        frame=envelope(control())
        messages=[{'role':'system','content':'Keep every original constraint.'},{'role':'user','content':'PRIVATE-one'}]
        schemas=[{'name':name,'description':'details '*100,'parameters':{'type':'object','properties':{'cmd':{'type':'string'}},'required':['cmd']}} for name in ('functions.exec_command','custom.lookup')]
        frame.update(messages_delta=messages,tool_schemas_delta=schemas,tool_catalog=[{'name':s['name']} for s in schemas])
        result,_=d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)
        worker=next(iter(parent.deliveries.values()))['worker_task']
        body=json.loads(worker.split('\n',1)[1].split('\nAdditional tool definitions',1)[0])
        self.assertEqual(body['messages_delta'],messages)
        self.assertEqual(body['deferred_schema_names'],['custom.lookup'])
        self.assertEqual(body['tool_schemas_delta'][0]['parameters'],schemas[0]['parameters'])
        self.assertEqual(json.loads(result)['schemas_delivered'],['functions.exec_command'])

    def test_explicit_metadata_lookup_expands_requested_nonhot_schema(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        frame=envelope(control())
        frame.update(metadata_lookup=True,tool_schemas_delta=[{'name':'custom.lookup','parameters':{'type':'object'}}])
        result,_=d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)
        self.assertEqual(json.loads(result)['schemas_delivered'],['custom.lookup'])

    def test_tool_only_delta_retains_catalog_and_goal_across_restart(self):
        parent=Parent()
        with tempfile.TemporaryDirectory() as temp:
            db=Path(temp)/'delta.sqlite3';d=NativeDispatcher(parent,db,poll_interval=.01)
            frame=envelope(control())
            frame['messages_delta']=[{'role':'user','content':'UNIQUE ORIGINAL GOAL '*300}]
            schemas=[{'name':'custom.lookup'+str(i),'description':'details '*500,'parameters':{'type':'object'}} for i in range(40)]
            frame.update(tool_schemas_delta=schemas,tool_catalog=[{'name':s['name']} for s in schemas])
            try:answer=json.loads(d.submit(json.dumps(frame),lambda _:None,time.monotonic()+5)[0])
            finally:d.close()
            initial=next(iter(parent.deliveries.values()))
            d=NativeDispatcher(parent,db,poll_interval=.01)
            try:
                frame.update(sequence=2,input_digest='next',action='append',worker_id=answer['worker_id'],reviewer_id=answer['reviewer_id'],
                             messages_delta=[{'role':'tool','tool_call_id':'local-call','content':'ACTUAL RESULT'}],tool_catalog=None,
                             audit_goal='UNIQUE ORIGINAL GOAL '*300)
                result=json.loads(d.submit(json.dumps(frame),lambda _:None,time.monotonic()+5)[0])
                delta=list(parent.deliveries.values())[-1]
                self.assertNotIn('UNIQUE ORIGINAL GOAL',json.dumps(delta))
                self.assertNotIn('deferred_schema_names',delta['worker_task'])
                self.assertNotIn('Additional tool definitions',delta['worker_task'])
                self.assertIn('ACTUAL RESULT',delta['worker_task'])
                self.assertEqual(result['schemas_delivered'],[])
                self.assertEqual(result['worker_id'],answer['worker_id'])
                self.assertLess(len(json.dumps(delta)),len(json.dumps(initial))//3)
                schemas[3]['parameters']={'type':'object','required':['changed']}
                frame.update(sequence=3,input_digest='changed')
                d.submit(json.dumps(frame),lambda _:None,time.monotonic()+5)
                changed=list(parent.deliveries.values())[-1]['worker_task']
                self.assertIn('custom.lookup3',changed)
                self.assertNotIn('custom.lookup4',changed)
                self.assertIn('\"required\":[\"changed\"]',changed)
                frame.update(sequence=4,input_digest='lookup',metadata_lookup=True,tool_schemas_delta=[schemas[3]])
                expanded=json.loads(d.submit(json.dumps(frame),lambda _:None,time.monotonic()+5)[0])
                self.assertEqual(expanded['schemas_delivered'],['custom.lookup3'])
            finally:d.close()

    def test_specialist_review_keeps_exact_goal_unit_and_boundaries_without_full_prompt_copy(self):
        from native_dispatch import reviewer_scope
        goal='Preserve all five armies and original tests.\nNo free soldiers.'
        unit={'id':'army-state','goal':'Validate locked slots','owns':['server/armies.go'],'contracts':['same transaction']}
        boundaries='You are one concurrent specialist, not the whole implementation. Edit ONLY owned files; preserve tests.'
        prompt='Implement your assigned unit in this authorized existing game workspace.\nCURRENT ITERATION GOAL (verbatim): '+goal+'\nWorkspace: local\nPARALLEL WORK UNIT: '+json.dumps(unit)+'\nALL INTERFACE CONTRACTS: '+('other unit details '*500)+'\n'+boundaries
        scope=reviewer_scope(prompt)
        self.assertEqual(scope['current_iteration_goal_verbatim'],goal)
        self.assertEqual(scope['assigned_unit'],unit)
        self.assertEqual(scope['ownership_and_checks_verbatim'],boundaries)
        self.assertLess(len(json.dumps(scope)),len(prompt)//3)
        self.assertEqual(reviewer_scope('Ordinary user instructions; never remove these.'),'Ordinary user instructions; never remove these.')
        ambiguous=prompt.replace(goal,goal+'\nWorkspace: a user-quoted example')
        self.assertEqual(reviewer_scope(ambiguous),ambiguous)
        self.assertEqual(reviewer_scope(prompt.replace('PARALLEL WORK UNIT: ','unknown: ')),prompt.replace('PARALLEL WORK UNIT: ','unknown: '))

    def test_new_user_delta_updates_reviewer_scope_verbatim(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        frame=envelope(control());answer=json.loads(d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)[0])
        frame.update(sequence=2,input_digest='new-goal',action='append',worker_id=answer['worker_id'],reviewer_id=answer['reviewer_id'],
                     messages_delta=[{'role':'user','content':'NEW AUTHORIZED CONSTRAINT'}])
        d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)
        self.assertIn('NEW AUTHORIZED CONSTRAINT',list(parent.deliveries.values())[-1]['review_task'])

    def test_expired_pending_pair_survives_restart_and_is_verified_retired_before_slot_reuse(self):
        class StuckParent(Parent):
            stuck=None
            def ask_tracked_until(self,text,track,deadline):
                frame=envelope(text)
                if frame['protocol']=='DOT_SESSION_ASYNC_RETIRE_V1':
                    self.calls.append(('retire',frame['job_id']))
                    return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'retire','job_id':frame['job_id'],
                        'worker_id':frame['worker_id'],'reviewer_id':frame['reviewer_id'],'status':'retired',
                        'worker_state':'running' if getattr(self,'bad_retire',False) else 'interrupted','reviewer_state':'completed','reason':'Fixture terminal status verified.'})
                result=json.loads(super().ask_tracked_until(text,track,deadline))
                if result.get('action')=='dispatch' and self.stuck is None:self.stuck=result['job_id']
                for item in result.get('results',[]):
                    if item['job_id']==self.stuck:item.update(status='pending',reply=None)
                return json.dumps(result)
        parent=StuckParent()
        with tempfile.TemporaryDirectory() as temp:
            db=Path(temp)/'jobs.sqlite3';d=NativeDispatcher(parent,db,max_pairs=1,poll_interval=.01,orphan_grace=.02)
            with self.assertRaises(GatewayError):d.submit(control('stale'),lambda _:None,time.monotonic()+.04)
            d.close();time.sleep(.04)
            d=NativeDispatcher(parent,db,max_pairs=1,poll_interval=.01,orphan_grace=.02)
            try:
                answer=json.loads(d.submit(control('new'),lambda _:None,time.monotonic()+2)[0])
                self.assertEqual(answer['session'],'new')
                self.assertEqual(d.row(parent.stuck)['status'],'retired')
                self.assertEqual(sum(1 for c in parent.calls if c==('dispatch',parent.stuck)),1)
                self.assertIn(('retire',parent.stuck),parent.calls)
                receipt=json.loads(d.row(parent.stuck)['metadata'])['retirement_receipt']
                self.assertEqual(receipt['worker_state'],'interrupted')
            finally:d.close()
        parent=StuckParent();parent.bad_retire=True
        d=NativeDispatcher(parent,max_pairs=1,poll_interval=.01,orphan_grace=.02)
        try:
            with self.assertRaises(GatewayError):d.submit(control('stale'),lambda _:None,time.monotonic()+.04)
            with self.assertRaises(GatewayError):d.submit(control('new'),lambda _:None,time.monotonic()+.35)
            self.assertEqual(len(parent.deliveries),1)
            self.assertEqual(d.row(parent.stuck)['status'],'retiring')
        finally:d.close()

    def test_expired_unknown_delivery_recovers_receipt_without_new_client_or_new_pair(self):
        parent=Parent();parent.lost_ack=True
        with tempfile.TemporaryDirectory() as temp:
            db=Path(temp)/'jobs.sqlite3';d=NativeDispatcher(parent,db,poll_interval=.01,orphan_grace=.02)
            with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+.04)
            d.close();time.sleep(.05)
            d=NativeDispatcher(parent,db,poll_interval=.01,orphan_grace=.02)
            try:
                until=time.monotonic()+1
                while time.monotonic()<until and d.snapshot()['counts'].get('completed',0)!=1:time.sleep(.02)
                self.assertEqual(d.snapshot()['counts'].get('completed'),1)
                self.assertEqual(len(parent.deliveries),1)
            finally:d.close()

    def test_same_request_retry_renews_lease_without_interrupt_or_redelivery(self):
        parent=Parent();parent.pending_polls=4
        d=NativeDispatcher(parent,poll_interval=.01,orphan_grace=.02);self.addCleanup(d.close)
        with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+.04)
        answer=json.loads(d.submit(control(),lambda _:None,time.monotonic()+2)[0])
        self.assertEqual(answer['session'],'one')
        self.assertEqual(len(parent.deliveries),1)
        self.assertEqual(d.snapshot()['counts'].get('retired',0),0)

    def test_lost_append_ack_recovers_current_final_event_without_resending_delta(self):
        class RecoveryParent(Parent):
            recoveries=0
            def ask_tracked_until(self,text,track,deadline):
                frame=envelope(text)
                if frame['protocol']=='DOT_SESSION_ASYNC_RECOVER_V1':
                    self.recoveries+=1
                    return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'recover','job_id':frame['job_id'],
                        'worker_id':frame['worker_id'],'reviewer_id':frame['reviewer_id'],'status':'completed',
                        'reply':json.dumps({'bridge_id':frame['expected_bridge_id'],'content':'Original native final event','tool_calls':[]})})
                return super().ask_tracked_until(text,track,deadline)
        parent=RecoveryParent();d=self.setup_dispatcher(parent)
        first=json.loads(d.submit(control(),lambda _:None,time.monotonic()+3)[0])
        frame=envelope(control(sequence=2,bridge='b'*32));frame.update(action='append',worker_id=first['worker_id'],reviewer_id=first['reviewer_id'])
        parent.lost_ack=True
        with self.assertRaises(GatewayError):d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)
        key=__import__('native_dispatch').fingerprint({k:frame[k] for k in ('protocol','session','generation','sequence','input_digest')})
        with d.condition:d.update(key,created=time.time()-181)
        until=time.monotonic()+2
        while time.monotonic()<until and d.snapshot()['counts'].get('completed',0)<2:time.sleep(.02)
        self.assertEqual(d.snapshot()['counts'].get('completed'),2)
        self.assertEqual(parent.recoveries,1)
        self.assertEqual(len(parent.deliveries),2)
        self.assertEqual(sum(1 for kind,_ in parent.calls if kind=='dispatch'),2)

    def test_recent_lost_ack_polls_original_receipt_before_fresh_parent_recovery(self):
        class RecentParent(Parent):
            recoveries=0
            def ask_tracked_until(self,text,track,deadline):
                if envelope(text)['protocol']=='DOT_SESSION_ASYNC_RECOVER_V1':
                    self.recoveries+=1
                    raise AssertionError('Fresh query can steer an unfinished original delivery')
                return super().ask_tracked_until(text,track,deadline)
        parent=RecentParent();d=self.setup_dispatcher(parent)
        first=json.loads(d.submit(control(),lambda _:None,time.monotonic()+3)[0])
        frame=envelope(control(sequence=2,bridge='b'*32));frame.update(action='append',worker_id=first['worker_id'],reviewer_id=first['reviewer_id'])
        parent.lost_ack=True
        with self.assertRaises(GatewayError):d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)
        answer=json.loads(d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)[0])
        self.assertEqual(answer['worker_id'],first['worker_id']);self.assertEqual(parent.recoveries,0)
        self.assertEqual(len(parent.deliveries),2)

    def test_unverifiable_creation_stops_polling_and_keeps_its_reservation_across_restart(self):
        class NoReceipt(Parent):
            attempts=0
            def ask_tracked_until(self,text,track,deadline):
                self.attempts+=1
                raise GatewayError(504,'dot_timeout','Fixture lost original parent receipt.')
        parent=NoReceipt()
        with tempfile.TemporaryDirectory() as temp:
            db=Path(temp)/'unverified.sqlite3';d=NativeDispatcher(parent,db,max_pairs=1,poll_interval=.01)
            try:
                with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+3)
                key=d.db.execute('select id from async_jobs').fetchone()[0]
                with d.condition:d.update(key,created=time.time()-301)
                until=time.monotonic()+2
                while time.monotonic()<until and d.row(key)['status']!='unverified':time.sleep(.02)
                self.assertEqual(d.row(key)['status'],'unverified')
                attempts=parent.attempts;time.sleep(.3);self.assertEqual(parent.attempts,attempts)
                self.assertEqual(d.snapshot()['blocked'][0]['code'],'native_dispatch_unverified')
            finally:d.close()
            d=NativeDispatcher(parent,db,max_pairs=1,poll_interval=.01)
            try:
                with self.assertRaisesRegex(GatewayError,'Automatic replay stopped'):d.submit(control(),lambda _:None,time.monotonic()+1)
                self.assertEqual(parent.attempts,attempts)
                self.assertEqual(d.snapshot()['unverified'],1)
                self.assertTrue(d.snapshot()['blocked'])
            finally:d.close()

    def test_collection_error_retries_without_a_new_http_caller_or_duplicate_delivery(self):
        class Once(Parent):
            bad=True
            def ask_tracked_until(self,text,track,deadline):
                if envelope(text)['protocol']=='DOT_SESSION_ASYNC_COLLECT_V1' and self.bad:
                    self.bad=False
                    raise GatewayError(502,'temporary_collection_error','Fixture dropped collection.')
                return super().ask_tracked_until(text,track,deadline)
        parent=Once();d=self.setup_dispatcher(parent)
        with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+2)
        until=time.monotonic()+1
        while time.monotonic()<until and d.snapshot()['counts'].get('completed',0)!=1:time.sleep(.02)
        self.assertEqual(d.snapshot()['counts'].get('completed'),1)
        self.assertEqual(len(parent.deliveries),1)

    def test_one_corrupt_result_does_not_fail_its_healthy_batch_sibling(self):
        class OneCorrupt(Parent):
            def ask_tracked_until(self,text,track,deadline):
                result=json.loads(super().ask_tracked_until(text,track,deadline))
                for item in result.get('results',[]):
                    if 'PRIVATE-bad' in self.deliveries[item['job_id']]['worker_task']:item['reply']='unparseable'
                return json.dumps(result)
        parent=OneCorrupt();d=self.setup_dispatcher(parent);gate=threading.Barrier(2)
        def run(name):
            gate.wait(1)
            try:return json.loads(d.submit(control(name,bridge='b'*32),lambda _:None,time.monotonic()+2)[0])['session']
            except GatewayError:return 'rejected'
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            answers=list(pool.map(run,('bad','good')))
        self.assertEqual(answers,['rejected','good'])

    def test_pending_ack_is_never_completion_and_same_job_replay_never_redelivers(self):
        parent=Parent();parent.pending_polls=2;d=self.setup_dispatcher(parent)
        first=d.submit(control(),lambda _:None,time.monotonic()+3)
        self.assertGreaterEqual(parent.collects,3)
        count=len(parent.calls)
        self.assertEqual(d.submit(control(),lambda _:None,time.monotonic()+3),first)
        self.assertEqual(len(parent.calls),count)
        self.assertEqual(len(parent.deliveries),1)

    def test_restart_collects_accepted_job_without_delivering_again_and_metadata_has_no_prompt(self):
        parent=Parent()
        with tempfile.TemporaryDirectory() as temp:
            file=Path(temp)/'jobs.sqlite3'
            d=NativeDispatcher(parent,file,poll_interval=.01)
            original=d._collect
            def stop_after_ack(jobs):
                raise GatewayError(504,'dot_timeout','Caller stopped before collection.')
            d._collect=stop_after_ack
            with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+3)
            d.close()
            self.assertNotIn(b'PRIVATE-one',file.read_bytes())
            parent.calls.clear()
            d2=NativeDispatcher(parent,file,poll_interval=.01)
            try:
                result,_=d2.submit(control(),lambda _:None,time.monotonic()+3)
                self.assertEqual(json.loads(result)['status'],'ok')
                self.assertTrue(all(c[0]=='collect' for c in parent.calls))
                self.assertEqual(len(parent.deliveries),1)
            finally:d2.close()

    def test_uncertain_dispatch_reuses_its_stable_receipt_identity(self):
        parent=Parent();parent.lost_ack=True;d=self.setup_dispatcher(parent)
        with self.assertRaises(GatewayError):d.submit(control(),lambda _:None,time.monotonic()+3)
        result,_=d.submit(control(),lambda _:None,time.monotonic()+3)
        self.assertEqual(json.loads(result)['status'],'ok')
        dispatches=[c[1] for c in parent.calls if c[0]=='dispatch']
        self.assertEqual(len(dispatches),2);self.assertEqual(len(set(dispatches)),1)
        self.assertEqual(len(parent.deliveries),1)

    def test_crossed_pair_or_stale_bridge_is_rejected(self):
        parent=Parent();parent.crossed=True;d=self.setup_dispatcher(parent)
        with self.assertRaisesRegex(GatewayError,'different native pair'):
            d.submit(control(bridge='a'*32),lambda _:None,time.monotonic()+3)

    def test_client_bridge_is_retained_with_final_result(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        reply,bridge=d.submit(control(bridge='b'*32),lambda _:None,time.monotonic()+3)
        self.assertEqual(bridge,'b'*32)
        self.assertEqual(json.loads(json.loads(reply)['reply'])['bridge_id'],bridge)

    def test_send_message_receipt_is_not_an_accepted_continuation(self):
        class SleepingParent(Parent):
            def ask_tracked_until(self,text,track,deadline):
                result=json.loads(super().ask_tracked_until(text,track,deadline))
                if envelope(text).get('action')=='append':result['worker_delivery']['tool']='send_message'
                return json.dumps(result)
        parent=SleepingParent();d=self.setup_dispatcher(parent)
        first=json.loads(d.submit(control(),lambda _:None,time.monotonic()+3)[0])
        frame=envelope(control(sequence=2,bridge='b'*32));frame.update(action='append',worker_id=first['worker_id'],reviewer_id=first['reviewer_id'])
        with self.assertRaisesRegex(GatewayError,'NATIVE_CONTINUATION_UNVERIFIED'):
            d.submit(json.dumps(frame),lambda _:None,time.monotonic()+3)

    def test_typographical_bridge_requires_same_worker_retransmission_with_unchanged_payload(self):
        class TypoParent(Parent):
            repairs=0
            changed=False
            def ask_tracked_until(self,text,track,deadline):
                f=envelope(text)
                if f['protocol']=='DOT_SESSION_ASYNC_BRIDGE_REPAIR_V1':
                    self.repairs+=1
                    child=json.loads(f['observed_reply']);child['bridge_id']=f['expected_bridge_id']
                    if self.changed:child['tool_calls']=[{'name':'must_not_execute','arguments':{}}]
                    return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'bridge_repair',
                        **{k:f[k] for k in ('job_id','worker_id','reviewer_id')},
                        'worker_delivery':{'tool':'followup_task','target':f['worker_id'],'accepted':True},'reply':json.dumps(child)})
                result=json.loads(super().ask_tracked_until(text,track,deadline))
                for item in result.get('results',[]):
                    child=json.loads(item['reply']);child['bridge_id']='bb_'+child['bridge_id'][2:];item['reply']=json.dumps(child)
                return json.dumps(result)
        parent=TypoParent();d=self.setup_dispatcher(parent)
        reply,bridge=d.submit(control(bridge='b'*32),lambda _:None,time.monotonic()+3)
        self.assertEqual(json.loads(json.loads(reply)['reply'])['bridge_id'],bridge)
        self.assertEqual(parent.repairs,1);self.assertEqual(len(parent.deliveries),1)
        parent.changed=True
        with self.assertRaisesRegex(GatewayError,'retransmission changed payload'):
            d.submit(control('changed',bridge='b'*32),lambda _:None,time.monotonic()+3)
        changed=d.db.execute("SELECT * FROM async_jobs WHERE identity LIKE '%changed%'").fetchone()
        self.assertIsNone(changed['result'])

    def test_unavailable_collection_is_bounded_without_redelivery(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        # Exercise the threshold directly to avoid a two-minute unit-test sleep.
        frame=envelope(control());key=__import__('native_dispatch').fingerprint({k:frame[k] for k in ('protocol','session','generation','sequence','input_digest')})
        with d.condition:
            now=time.time();d.db.execute('INSERT INTO async_jobs(id,identity,status,created,updated) VALUES(?,?,?,?,?)',(key,json.dumps(frame),'accepted',now-121,now))
            request={'invalid_polls':0,'deadline':time.monotonic()+600}
            row=d.row(key)
            d._bound_collection_failure(key,request,row);d._bound_collection_failure(key,request,row)
            with self.assertRaisesRegex(GatewayError,'NATIVE_CONTINUATION_UNVERIFIED'):d._bound_collection_failure(key,request,row)
            self.assertLess(d.row(key)['lease_until'],time.time())
        self.assertEqual(parent.deliveries,{})

    def test_previous_turn_answer_remains_pending_until_current_bridge_finishes(self):
        parent=Parent();parent.stale_polls=1;d=self.setup_dispatcher(parent)
        reply,bridge=d.submit(control(bridge='b'*32),lambda _:None,time.monotonic()+3)
        self.assertGreaterEqual(parent.collects,2)
        self.assertEqual(json.loads(json.loads(reply)['reply'])['bridge_id'],bridge)

    def test_malformed_completed_client_answer_is_preserved_for_strict_decoder(self):
        class MalformedParent(Parent):
            def ask_tracked_until(self,text,track,deadline):
                result=json.loads(super().ask_tracked_until(text,track,deadline))
                for value in result.get('results',[]):value['reply']+=' EXTRA'
                return json.dumps(result)
        from tool_bridge import decode_reply,BridgeError
        parent=MalformedParent();d=self.setup_dispatcher(parent)
        reply,bridge=d.submit(control(bridge='b'*32),lambda _:None,time.monotonic()+3)
        raw=json.loads(reply)['reply']
        self.assertTrue(raw.endswith(' EXTRA'))
        with self.assertRaises(BridgeError):decode_reply(raw,{},'auto',False,bridge)
        with self.assertRaises(BridgeError):decode_reply(raw,{},'required',False,bridge)
        self.assertEqual(d.snapshot()['pending_pairs'],0)

    def test_unsupported_image_forwarding_fails_before_native_delivery(self):
        parent=Parent();d=self.setup_dispatcher(parent)
        with self.assertRaisesRegex(GatewayError,'parent-vision') as error:
            d.submit(control(),lambda _:None,time.monotonic()+3,{'sha':{'file_id':'real-image'}})
        self.assertEqual(error.exception.status,400)
        self.assertEqual(parent.calls,[])

    def test_rejected_dispatch_keeps_the_original_reason_and_does_not_turn_into_502(self):
        class RejectParent(Parent):
            def ask_tracked_until(self,text,track,deadline):
                value=envelope(text);self.calls.append(('dispatch',value['job_id']))
                return json.dumps({'protocol':'DOT_NATIVE_ASYNC_V1','action':'dispatch','job_id':value['job_id'],
                                   'status':'unsupported','worker_id':None,'reviewer_id':None,'reason':'Image forwarding is unavailable.'})
        parent=RejectParent();d=self.setup_dispatcher(parent)
        for _ in range(2):
            with self.assertRaisesRegex(GatewayError,'Image forwarding is unavailable') as error:
                d.submit(control(),lambda _:None,time.monotonic()+3)
            self.assertEqual(error.exception.status,400)
            self.assertEqual(error.exception.code,'native_async_unsupported')
        self.assertEqual(len(parent.calls),1)


if __name__=='__main__':unittest.main()
