"""Destination recovery and bounded batch delivery."""
import time

class Circuit:
    def __init__(self):
        self.until = 0.0
        self.state = 'closed'
        self.recoveries = 0
        self.opened = None
        self.last_outage_seconds = 0.0
    def fail(self, delay=5):
        if self.opened is None:
            self.opened = time.monotonic()
        self.state = 'open'
        self.until = time.monotonic() + delay
    def ready(self):
        return time.monotonic() >= self.until
    def recover(self):
        if self.opened is not None:
            self.last_outage_seconds = time.monotonic()-self.opened
            self.recoveries += 1
        self.opened = None
        self.state = 'closed'
        self.until = 0.0
    def status(self):
        return dict(state=self.state, recoveries=self.recoveries, retry_in_seconds=max(0,self.until-time.monotonic()), last_outage_seconds=self.last_outage_seconds)

async def drain(items, send, storage, circuit, delivered):
    # Preserve ordering within each contiguous retention-policy group.
    while items:
        rp = items[0]['payload']['retention_policy']
        n = 1
        while n < len(items) and items[n]['payload']['retention_policy'] == rp:
            n += 1
        group, items = items[:n], items[n:]
        if not await deliver_group(group, rp, send, storage, circuit, delivered):
            return False
    return True

async def deliver_group(group, rp, send, storage, circuit, delivered):
    lines = [line for item in group for line in item['payload']['lines']]
    result = await send(lines, rp)
    if result == 'ok':
        storage.acknowledge_many([item['id'] for item in group])
        delivered(len(group))
        return True
    if result == 'invalid':
        if len(group) > 1:
            mid = len(group)//2
            return (await deliver_group(group[:mid],rp,send,storage,circuit,delivered) and await deliver_group(group[mid:],rp,send,storage,circuit,delivered))
        storage.quarantine(group[0]['id'], 'Influx rejected payload (400/413/422)')
        return True
    circuit.fail()
    return False
