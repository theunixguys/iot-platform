"""Process-local operational monitoring; Linux, single asyncio worker."""
import os
import time
import shutil
from pathlib import Path

class Monitor:
    def __init__(self):
        self.workers = {}
        self.deliveries = {k: dict(attempts=0, failures=0, last_ms=0.0, max_ms=0.0, total_ms=0.0, last_success=None) for k in ('influxdb','discord')}
        self.snapshot = None
        self.influx_ok = None
        self.checkpoint_ok = None
        self.sample_mono = None
        self.cpu = (time.monotonic(), time.process_time())

    def register(self, name, stale_after):
        self.workers[name] = dict(last_progress=time.monotonic(), stale_after=stale_after, errors=0, last_error=None, task=None)

    def tick(self, name):
        self.workers[name]['last_progress'] = time.monotonic()
        self.workers[name]['last_error'] = None

    def error(self, name):
        w = self.workers[name]
        w['errors'] += 1
        w['last_error'] = time.time()

    def delivery(self, name, start, success):
        d = self.deliveries[name]
        ms = (time.monotonic()-start)*1000
        d['attempts'] += 1
        d['failures'] += int(not success)
        d['last_ms'] = ms
        d['max_ms'] = max(d['max_ms'], ms)
        d['total_ms'] += ms
        if success:
            d['last_success'] = time.time()

    def worker_status(self):
        now = time.monotonic()
        result = {}
        for name,w in self.workers.items():
            age = now-w['last_progress']
            status = 'stopped' if w['task'] is not None and w['task'].done() else 'stale' if age > w['stale_after'] else 'error' if w['last_error'] is not None else 'ok'
            result[name] = dict(status=status, progress_age_seconds=round(age,2), errors=w['errors'], last_error_epoch=w['last_error'])
        return result

    def collect(self, storage):
        stats = storage.stats()
        disk = shutil.disk_usage(storage.DB_PATH.parent)
        now, cpu = time.monotonic(), time.process_time()
        elapsed = now-self.cpu[0]
        cpu_pct = 100*(cpu-self.cpu[1])/elapsed if elapsed > 0 else 0.0
        self.cpu = (now,cpu)
        rss = int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
        db_bytes = sum(p.stat().st_size for p in (storage.DB_PATH, Path(str(storage.DB_PATH)+'-wal'), Path(str(storage.DB_PATH)+'-shm')) if p.exists())
        queues = {k: stats['queues'].get(k,dict(pending=0,retrying=0,oldest_age_seconds=0.0)) for k in ('influxdb','discord')}
        deliveries = {k: {**v, 'mean_ms': v['total_ms']/v['attempts'] if v['attempts'] else 0.0} for k,v in self.deliveries.items()}
        self.snapshot = dict(dead_letter_count=storage.dead_letter_count(), sample_epoch=time.time(), rss_bytes=rss, cpu_percent=round(cpu_pct,2), database_bytes=db_bytes, disk_free_bytes=disk.free, disk_used_percent=round(100*disk.used/disk.total,2), queues=queues, blocked_items=stats['blocked_items'], deliveries=deliveries)
        self.sample_mono = now
        return self.snapshot

    def status(self):
        workers = self.worker_status()
        issues = [f'worker_{k}_{v["status"]}' for k,v in workers.items() if v['status'] != 'ok']
        if self.influx_ok is False: issues.append("influx_unreachable")
        if self.checkpoint_ok is False: issues.append("metrics_checkpoint_failed")
        s = self.snapshot
        age = None if self.sample_mono is None else time.monotonic()-self.sample_mono
        if s is None:
            return dict(status='degraded' if issues else 'starting', issues=issues, workers=workers, sample=None, sample_age_seconds=None)
        if age > 45: issues.append('monitor_sample_stale')
        if s.get('dead_letter_count',0): issues.append('dead_letters_present')
        if getattr(self,'circuit',None) and self.circuit.state != 'closed': issues.append('influx_circuit_open')
        if s['disk_free_bytes'] < 512*1024**2 or s['disk_used_percent'] >= 95: issues.append('disk_space_low')
        for k,q in s['queues'].items():
            if q['pending'] >= 1000: issues.append(f'{k}_queue_depth')
            if q['oldest_age_seconds'] >= 120: issues.append(f'{k}_queue_age')
        return dict(status='degraded' if issues else 'ok', issues=issues, workers=workers, sample=s, sample_age_seconds=round(age,2), circuits={'influxdb':self.circuit.status()} if getattr(self,'circuit',None) else {})

    def fields(self):
        status = self.status()
        s = status['sample']
        if s is None: return {}
        fields = {k:v for k,v in s.items() if isinstance(v,(int,float))}
        if getattr(self,'circuit',None):
            fields.update({'influx_circuit_state':self.circuit.state,'influx_circuit_recoveries':self.circuit.recoveries,'influx_last_outage_seconds':self.circuit.last_outage_seconds})
        fields['healthy'] = status['status']=='ok'
        fields['issue_count'] = len(status['issues'])
        for k,q in s['queues'].items():
            fields.update({f'{k}_queue_{n}':v for n,v in q.items()})
        for k,d in s['deliveries'].items():
            fields.update({f'{k}_delivery_{n}':v for n,v in d.items() if v is not None})
        for k,w in status['workers'].items():
            fields.update({f'{k}_worker_healthy':w['status']=='ok',f'{k}_worker_progress_age_seconds':w['progress_age_seconds'],f'{k}_worker_errors':w['errors']})
        return fields
