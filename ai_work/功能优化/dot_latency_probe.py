"""Offline Responses latency experiments. Run with py -3.11 -B from any directory."""
import contextlib
import http.client
import io
import json
from pathlib import Path
import re
import sys
import threading

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dot_sessions import DotSessions
from gateway import make_server
from test_direct import Fixture, backend
from test_dot_sessions import Master


class ScriptedReader(Master):
    """Return fixed calls only. No files are read and no model is contacted."""

    def __init__(self, names):
        super().__init__()
        self.remaining = names.copy()

    def ask(self, prompt):
        frame = json.loads(prompt.rsplit('\n', 1)[1])
        bridge = frame.get('response_bridge_id') or re.search(
            r'"bridge_id":"([a-f0-9]{32})"', frame['request_instructions'])[1]
        take = len(self.remaining) if frame['request_options']['parallel_tool_calls'] else 1
        names, self.remaining = self.remaining[:take], self.remaining[take:]
        calls = [dict(name='Read', arguments={'path': name}) for name in names]
        self.reply_override = json.dumps(dict(bridge_id=bridge, content='' if calls else 'done', tool_calls=calls))
        receipt = json.loads(super().ask(prompt))
        receipt['native_model'] = 'gpt-6.3-astra'
        return json.dumps(receipt)


def responses(server, body, key):
    conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=4)
    try:
        conn.request('POST', '/v1/responses', json.dumps(body), headers={
            'Content-Type': 'application/json', 'Authorization': 'Bearer local-demo',
            'X-Dot-Session-ID': 'fixture', 'Idempotency-Key': key})
        response = conn.getresponse()
        data = response.read()
        assert response.status == 200, (response.status, data)
        if body.get('stream'):
            return json.loads([line[6:] for line in data.splitlines() if line.startswith(b'data: ')][-1])['response']
        return json.loads(data)
    finally:
        conn.close()


def experiment(parallel, count=4, argument_chars=12):
    names = [str(i) + 'a' * (argument_chars - 1) for i in range(count)]
    reader = ScriptedReader(names)
    history = [dict(role='user', content='Read four independent fixtures.')]
    tool = dict(type='function', name='Read', parameters={'type': 'object',
                'properties': {'path': {'type': 'string'}}, 'required': ['path']})
    store = DotSessions(':memory:', native_model='gpt-6.3-astra')
    calls_seen, flags = [], []
    with make_server(0, 'local-demo', reader, session_router=store) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        try:
            for i in range(count + 1):
                payload = dict(model='dot', input=history, tools=[tool], parallel_tool_calls=parallel)
                result = responses(server, payload, str(i))
                flags.append(result['parallel_tool_calls'])
                calls = [item for item in result['output'] if item['type'] == 'function_call']
                if i == 0:
                    replay = responses(server, dict(payload, stream=True), str(i))
                    assert replay == result and len(reader.frames) == 1
                if not calls:
                    assert result['output'][0]['content'][0]['text'] == 'done'
                    break
                history.extend(calls)
                for item in reversed(calls):
                    name = json.loads(item['arguments'])['path']
                    calls_seen.append(name)
                    history.append(dict(type='function_call_output', call_id=item['call_id'], output='fixed result'))
            else:
                raise AssertionError('No final answer')
        finally:
            server.shutdown()
            thread.join()
    assert sorted(calls_seen) == sorted(names)
    assert all(flag is parallel for flag in flags)
    assert len(reader.frames) == (2 if parallel else count + 1)
    assert len(set(f['generation'] for f in reader.frames)) == 1
    for frame in reader.frames:
        ids = {call['id'] for call in frame['tool_result_calls']}
        assert ids == {m['tool_call_id'] for m in frame['messages_delta'] if m['role'] == 'tool'}
    return dict(parallel_requested=parallel, parallel_reported=flags, mock_dispatches=len(reader.frames),
                tools=len(calls_seen), control_chars=list(map(len, reader.prompts)),
                header_chars=[len(p.rsplit('\n', 1)[0]) for p in reader.prompts],
                arguments_repeated_chars=sum(len(t['function'].get('arguments', ''))
                    for f in reader.frames for t in f['tool_result_calls']))


def poll_model(delay, rtt=.3):
    """Independent simulation, fixed GET cost, snapshot at start of GET."""
    lag, reads = [], []
    for ms in range(30000, 40000):
        ready, t, count = ms / 1000, 0., 1
        while t < ready:
            t += rtt + delay
            count += 1
        lag.append(t + rtt - ready)
        reads.append(count)
    return dict(delay_s=delay, mean_lag_s=round(sum(lag)/len(lag), 3),
                mean_reads=round(sum(reads)/len(reads), 2))


def changing_snapshot():
    """Hypothetical upstream, not a claim about actual Dot behavior."""
    class Updating(Fixture):
        reads = 0

        def route(self, method, path, raw):
            status, value = super().route(method, path, raw)
            if path.endswith('messages?limit=32'):
                self.reads += 1
                row = next(r for r in value['items'] if r['id'] == 'answer')
                row['content']['text'] = self.nonce + '\n' + ('4' if self.reads == 1 else '42')
            return status, value

    fixture = Updating()
    result = backend(fixture, timeout=3).ask('17+25')
    return dict(first_snapshot='4', later_snapshot='42', accepted=result,
                reads=fixture.reads, sends=fixture.posts)


if __name__ == '__main__':
    with contextlib.redirect_stderr(io.StringIO()):
        for parallel in (False, True):
            print(json.dumps(experiment(parallel)))
        print(json.dumps(experiment(True, argument_chars=3000)))
        for pause in (2, 1, .5):
            print(json.dumps(poll_model(pause)))
        print(json.dumps(changing_snapshot()))
