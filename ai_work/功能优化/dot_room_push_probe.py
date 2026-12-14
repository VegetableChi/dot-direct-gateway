"""Offline only. Drive the real Direct polling loop with a synthetic clock and room."""
import contextlib
import json
import os
from pathlib import Path
from statistics import mean
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from test_direct import Fixture, backend


class Room(Fixture):
    """A notification only interrupts waiting. The real matcher always reads history."""

    def __init__(self, ready_ms, events, guard, rtt_ms=300):
        super().__init__()
        self.ready_ms = ready_ms
        self.rtt_ms = rtt_ms
        self.now = self.reads = 0
        self.events = sorted(events)
        self.seen = set()
        self.guard = guard
        self.recheck = None

    def route(self, method, path, raw):
        if path.endswith('/messages?limit=32'):
            self.reads += 1
            self.no_answer = self.now < self.ready_ms
            self.now += self.rtt_ms
        return super().route(method, path, raw)

    def monotonic(self):
        return self.now / 1000

    time = monotonic

    def sleep(self, seconds):
        until = self.now + round(seconds * 1000)
        if self.recheck is not None:
            until = max(self.now, min(until, self.recheck))
            self.recheck = None
        while self.events and self.events[0][0] <= until:
            at, room, kind, event_id = self.events.pop(0)
            if room != 'room-test' or kind not in ('add', 'update') or event_id in self.seen:
                continue
            self.seen.add(event_id)
            # Preserve an event received while a previous history read was in flight.
            self.now = max(self.now, at)
            if self.guard:
                # A push can precede REST visibility. Keep the former poll time
                # and allow one quick recheck if this read still misses.
                self.recheck = min(until, self.now + self.rtt_ms + 200)
            return
        self.now = until


def trial(ready_ms, fallback, events, guard=False):
    room = Room(ready_ms, events, guard)
    client = backend(room, timeout=60)
    client.poll = fallback
    with patch('direct.time', room):
        answer = client.ask('17+25')
    assert room.posts == 1 and answer == '42' and room.now >= ready_ms
    return room.now - ready_ms, room.reads


def scenarios():
    # No live connections. All event times and transport costs are assumptions.
    for label, fallback, offset in [
        ('current', 2, None), ('wake', 2, 100), ('wake_slow_link', 2, 500),
        ('sparse_fallback', 8, 100), ('missed_sparse', 8, None),
        ('push_before_visible', 2, -100), ('early_guarded', 2, -100),
    ]:
        results = []
        for ready in range(30000, 40000, 10):
            events = [] if offset is None else [(ready + offset, 'room-test', 'add', 'event1')]
            results.append(trial(ready, fallback, events, guard=label == 'early_guarded'))
        lag, reads = zip(*results)
        print(json.dumps(dict(scenario=label, n=len(results), mean_detection_ms=round(mean(lag), 1),
                              max_detection_ms=max(lag), mean_reads=round(mean(reads), 2))))
    noisy = [(1000, 'other-room', 'add', 'a'), (2200, 'room-test', 'typing', 'b'),
             (2600, 'room-test', 'idle', 'c'), (4000, 'room-test', 'update', 'early'),
             (4100, 'room-test', 'update', 'early'), (33000, 'room-test', 'add', 'final')]
    assert trial(32700, 2, noisy) == trial(32700, 2, [noisy[3], noisy[-1]])
    assert trial(2310, 2, [(2400, 'room-test', 'add', 'x')]) == (590, 3)


if __name__ == '__main__':
    # Silence the fixture's per-request timing output, including its random IDs.
    with open(os.devnull, 'w') as sink, contextlib.redirect_stderr(sink):
        scenarios()
