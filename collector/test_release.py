import unittest,tempfile,asyncio,os
from pathlib import Path
import storage,alerts,httpx
class Tests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();storage.DB_PATH=Path(self.tmp.name)/'db';storage.initialize();storage.LIMITS.update(max_items=3,reserved_items=1,min_free_bytes=0)
 def tearDown(self): self.tmp.cleanup()
 def test_capacity(self):
  item=('influxdb',{'critical':False,'lines':['x'],'retention_policy':'telemetry'})
  for i in range(2): storage.commit_telemetry('d',{'sequence':i},i,i,[item])
  with self.assertRaises(storage.QueueFull): storage.commit_telemetry('d',{'sequence':2},2,2,[item])
  self.assertEqual(storage.load_devices()['d']['payload']['sequence'],1)
  storage.commit_telemetry('d',{'sequence':3},3,3,[('influxdb',{'lines':['event']})],retired_boot='old')
  self.assertTrue(storage.is_retired_boot('d','old'))
 def test_dependency(self):
  storage.commit_telemetry('d',{},1,1,[('influxdb',{'lines':['x']})],[{'rule_id':'r'}])
  self.assertFalse(storage.get_pending('discord'))
  storage.quarantine(storage.get_pending('influxdb')[0]['id'],'bad')
  self.assertEqual(storage.dead_letter_count(),2);self.assertFalse(storage.get_pending('discord'))
 def test_rate_limit(self):
  async def run():
   os.environ['TEST_WEBHOOK']='https://example.invalid/webhook'
   async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(429,json={'retry_after':12.5}))) as c:
    self.assertEqual(await alerts.deliver_notification_detailed(c,{'webhook_env':'TEST_WEBHOOK','body':{}}),(False,'Discord HTTP 429',12.5,False))
  asyncio.run(run())
if __name__=='__main__':unittest.main()
