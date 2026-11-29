import asyncio,io,logging,struct,unittest
from collections import defaultdict,Counter
from unittest.mock import patch
from telethon.errors import InvalidBufferError
from telegram_upload.client import telegram_upload_client as m

class Harness(m.TelegramUploadClient):
    def __init__(self, fail=None):
        self.parallel_upload_blocks=3;self._upload_senders=[]
        self._log=defaultdict(lambda:logging.getLogger('test'))
        self.calls=[];self.fail=fail;self.closed=0;self.disconnect_count=0;self.connected=0
    async def __call__(self,request):
        index=request.file_part;self.calls.append((index,request.file_id))
        if self.fail:return await self.fail(index,self.calls)
        return True
    async def _close_upload_senders(self):self.closed+=1
    async def disconnect(self):self.disconnect_count+=1
    async def connect(self):self.connected+=1

class ReliabilityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        async def read(fn,*args):return fn(*args)
        self.reader=patch.object(m.asyncio,'to_thread',read);self.reader.start()
    def tearDown(self):self.reader.stop()
    async def upload(self,client,progress=None):
        return await client.upload_file(io.BytesIO(b'x'*3072),part_size_kb=1,file_name='test.bin',progress_callback=progress)
    async def test_retries_only_failed_part_and_counts_confirmations(self):
        progress=[];sleeps=[];seen=Counter()
        async def fail(index,calls):
            seen[index]+=1
            if index==1 and seen[index]==1:raise InvalidBufferError(struct.pack('<i',-429))
            return True
        async def sleep(seconds):sleeps.append(seconds)
        c=Harness(fail)
        with patch.object(m.asyncio,'sleep',sleep),patch.object(m,'MAX_RECONNECT_RETRIES',1):
            result=await self.upload(c,lambda current,total:progress.append(current))
        self.assertEqual(seen,{0:1,1:2,2:1});self.assertEqual(sleeps,[10])
        self.assertEqual(progress,[1024,2048,3072]);self.assertEqual(c.disconnect_count,1)
        self.assertEqual(len({fid for _,fid in c.calls}),1);self.assertEqual(result.parts,3)
    async def test_incomplete_read_is_retried_instead_of_aborting_cli(self):
        seen=Counter();pauses=[]
        async def fail_once(index,calls):
            seen[index]+=1
            if index==1 and seen[index]==1:
                raise asyncio.IncompleteReadError(b'',8)
            return True
        async def sleep(seconds):pauses.append(seconds)
        c=Harness(fail_once)
        with patch.object(m.asyncio,'sleep',sleep),patch.object(m,'MAX_RECONNECT_RETRIES',1):
            result=await self.upload(c)
        self.assertEqual(result.parts,3)
        self.assertEqual(seen,{0:1,1:2,2:1})
        self.assertEqual(pauses,[10])
        self.assertEqual(c.disconnect_count,1)

    async def test_timeout_finishes_and_cleans_up(self):
        async def stuck(index,calls):return await asyncio.Future()
        c=Harness(stuck)
        with patch.object(m,'PART_TIMEOUT',.01),patch.object(m,'MAX_RECONNECT_RETRIES',0):
            with self.assertRaises(asyncio.TimeoutError):await asyncio.wait_for(self.upload(c),.5)
        self.assertEqual(c.closed,1)
    async def test_non_transient_errors_are_not_retried(self):
        async def broken(index,calls):raise ValueError('permanent error')
        c=Harness(broken)
        with self.assertRaisesRegex(ValueError,'permanent'):await self.upload(c)
        self.assertEqual(len(c.calls),3);self.assertEqual(c.disconnect_count,0);self.assertEqual(c.closed,1)
    async def test_exhausted_retries_raise_and_consume_all_errors(self):
        async def fail(index,calls):raise ConnectionError('offline')
        async def sleep(seconds):pass
        c=Harness(fail);errors=[];loop=asyncio.get_running_loop();previous=loop.get_exception_handler()
        loop.set_exception_handler(lambda loop,context:errors.append(context))
        try:
            with patch.object(m.asyncio,'sleep',sleep),patch.object(m,'MAX_RECONNECT_RETRIES',1):
                with self.assertRaises(ConnectionError):await self.upload(c)
            self.assertEqual(len(c.calls),6);self.assertEqual(c.disconnect_count,1);self.assertFalse(errors)
        finally:loop.set_exception_handler(previous)
    async def test_cancellation_cleans_tasks(self):
        started=asyncio.Event()
        async def stuck(index,calls):started.set();return await asyncio.Future()
        c=Harness(stuck);task=asyncio.create_task(self.upload(c));await started.wait();task.cancel()
        with self.assertRaises(asyncio.CancelledError):await task
        self.assertEqual(c.closed,1)
        await asyncio.sleep(0)
        self.assertFalse([t for t in asyncio.all_tasks() if t is not asyncio.current_task() and not t.done()])
    async def test_big_file_retries_raw_sender_without_resending_confirmed_parts(self):
        seen=Counter();c=Harness();progress=[]
        class Raw:
            def send(self,request):
                future=asyncio.get_running_loop().create_future()
                seen[request.file_part]+=1
                if request.file_part==1 and seen[1]==1:
                    future.set_exception(InvalidBufferError(struct.pack('<i',-429)))
                else:future.set_result(True)
                return future
        raw=Raw()
        async def pool():return [c,raw]
        async def sleep(seconds):pass
        c._upload_requesters=pool
        data=b'x'*(11*1024*1024)
        with patch.object(m.asyncio,'sleep',sleep),patch.object(m,'MAX_RECONNECT_RETRIES',1):
            result=await c.upload_file(io.BytesIO(data),part_size_kb=512,file_name='big.bin',progress_callback=lambda n,t:progress.append(n))
        self.assertEqual(result.parts,22)
        self.assertEqual(seen[1]+sum(index==1 for index,_ in c.calls),2)
        self.assertEqual(len(c.calls)+sum(seen.values()),23)
        self.assertEqual(progress[-1],len(data));self.assertEqual(c.disconnect_count,1)

    async def test_cleanup_retrieves_sender_disconnect_exception(self):
        import gc
        from telethon.network import MTProtoSender
        c=Harness();loop=asyncio.get_running_loop();errors=[]
        previous=loop.get_exception_handler()
        loop.set_exception_handler(lambda loop,context:errors.append(context))
        try:
            sender=MTProtoSender(None,loggers=c._log)
            sender._disconnected=loop.create_future()
            sender._disconnected.set_exception(asyncio.IncompleteReadError(b'',8))
            c._upload_senders=[sender]
            await m.TelegramUploadClient._close_upload_senders(c)
            await asyncio.sleep(0)
            del sender
            gc.collect()
            await asyncio.sleep(0)
            self.assertFalse(errors,errors)
        finally:loop.set_exception_handler(previous)

    async def test_normal_upload_has_correct_md5_and_complete_progress(self):
        import hashlib
        c=Harness();progress=[];result=await self.upload(c,lambda current,total:progress.append(current))
        self.assertEqual(result.md5_checksum,hashlib.md5(b'x'*3072).hexdigest())
        self.assertEqual(progress[-1],3072);self.assertEqual(c.disconnect_count,0)

if __name__=='__main__':unittest.main()
