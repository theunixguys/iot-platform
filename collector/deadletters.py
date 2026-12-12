"""Offline maintenance: stop collector before modifying queue records."""
import argparse,json,time
import storage

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['list','show','ack','purge','replay'])
    p.add_argument('id',type=int,nargs='?')
    p.add_argument('--confirm',action='store_true')
    a=p.parse_args()
    storage.initialize()
    with storage.connection() as c:
        if a.action=='list':
            print(json.dumps([dict(r) for r in c.execute('SELECT original_id,destination,reason,quarantined_at FROM dead_letters ORDER BY original_id')],indent=2));return
        if a.id is None: p.error('ID required')
        r=c.execute('SELECT * FROM dead_letters WHERE original_id=?',(a.id,)).fetchone()
        if r is None: p.error('Unknown ID')
        if a.action=='show': print(json.dumps(dict(r),indent=2));return
        if not a.confirm: p.error('Stop collector and supply --confirm')
        if a.action=='replay':
            # Never independently replay a dependent alert: original dependencies are lost.
            if r['destination']!='influxdb': p.error('Only InfluxDB records can be replayed safely; dependent alerts require manual review')
            storage.queue_deliveries(c,'maintenance',[(r['destination'],json.loads(r['payload']))])
        if a.action=='ack':
            c.execute('CREATE TABLE IF NOT EXISTS acknowledged_dead_letters (original_id INTEGER PRIMARY KEY, record TEXT NOT NULL, acknowledged_at REAL NOT NULL)')
            c.execute('INSERT INTO acknowledged_dead_letters VALUES (?,?,?)',(a.id,json.dumps(dict(r)),time.time()))
        c.execute('DELETE FROM dead_letters WHERE original_id=?',(a.id,))
        print(a.action, a.id)
if __name__=='__main__': main()
