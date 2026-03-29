#!/usr/bin/env python3
"""msg_queue - In-memory message queue with acknowledgment and dead letter."""
import sys, time
from collections import deque, defaultdict

class Message:
    def __init__(self, body, msg_id=None, headers=None):
        self.body = body
        self.id = msg_id or id(self)
        self.headers = headers or {}
        self.attempts = 0
        self.created = time.monotonic()

class MessageQueue:
    def __init__(self, max_attempts=3):
        self.queues = defaultdict(deque)
        self.inflight = {}  # msg_id -> (queue_name, msg)
        self.dlq = defaultdict(list)
        self.max_attempts = max_attempts
    def send(self, queue, body, headers=None):
        msg = Message(body, headers=headers)
        self.queues[queue].append(msg)
        return msg.id
    def receive(self, queue, count=1):
        msgs = []
        for _ in range(min(count, len(self.queues[queue]))):
            msg = self.queues[queue].popleft()
            msg.attempts += 1
            self.inflight[msg.id] = (queue, msg)
            msgs.append(msg)
        return msgs
    def ack(self, msg_id):
        if msg_id in self.inflight:
            del self.inflight[msg_id]
            return True
        return False
    def nack(self, msg_id):
        if msg_id in self.inflight:
            queue, msg = self.inflight.pop(msg_id)
            if msg.attempts >= self.max_attempts:
                self.dlq[queue].append(msg)
            else:
                self.queues[queue].appendleft(msg)
            return True
        return False
    def depth(self, queue):
        return len(self.queues[queue])

def test():
    mq = MessageQueue(max_attempts=2)
    mid = mq.send("tasks", "do stuff")
    assert mq.depth("tasks") == 1
    msgs = mq.receive("tasks")
    assert len(msgs) == 1
    assert msgs[0].body == "do stuff"
    assert mq.depth("tasks") == 0
    mq.nack(msgs[0].id)
    assert mq.depth("tasks") == 1
    msgs2 = mq.receive("tasks")
    mq.nack(msgs2[0].id)
    assert mq.depth("tasks") == 0
    assert len(mq.dlq["tasks"]) == 1
    mid2 = mq.send("tasks", "ok")
    msgs3 = mq.receive("tasks")
    assert mq.ack(msgs3[0].id)
    assert mq.depth("tasks") == 0
    print("msg_queue: all tests passed")

if __name__ == "__main__":
    test() if "--test" in sys.argv else print("Usage: msg_queue.py --test")
