import hashlib
import http.client
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest

from gateway import GatewayError,make_server
from native_context import ContextStore,bootstrap


@unittest.skipUnless(os.name=='nt','Windows DPAPI context persistence')
class NativeContextTests(unittest.TestCase):
    def test_exact_context_is_encrypted_bound_and_recoverable_without_master_key_delivery(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'context.sqlite3';db=sqlite3.connect(path)
            store=ContextStore(db,'fixture-gateway-master-secret','http://127.0.0.1:8789')
            key='a'*64;raw='{"private":"EXACT_PRIVATE_CONTEXT_汉字"}'.encode()
            manifest=store.save(key,raw)
            self.assertNotEqual(manifest['token'],'fixture-gateway-master-secret')
            self.assertEqual(manifest['sha256'],hashlib.sha256(raw).hexdigest())
            self.assertEqual(store.read(key,manifest['token']),raw)
            for bad in ['bad','é','b'*64]:
                with self.assertRaises(GatewayError):store.read(key,bad)
            with self.assertRaises(GatewayError):store.read('b'*64,manifest['token'])
            with self.assertRaises(GatewayError):store.save(key,b'different original context')
            db.close()
            self.assertNotIn(b'EXACT_PRIVATE_CONTEXT',path.read_bytes())
            reopened=sqlite3.connect(path);store2=ContextStore(reopened,'fixture-gateway-master-secret','http://127.0.0.1:8789')
            self.assertEqual(store2.read(key,manifest['token']),raw)
            with reopened:reopened.execute('UPDATE async_contexts SET expires=?',(time.time()-1,))
            with self.assertRaises(GatewayError):store2.read(key,manifest['token'])
            reopened.close()

    def test_scoped_http_context_download_requires_capability_and_preserves_exact_bytes(self):
        db=sqlite3.connect(':memory:',check_same_thread=False)
        store=ContextStore(db,'fixture-master-key','http://127.0.0.1:8789')
        raw=b'{"exact":"task input bytes"}';key='c'*64;manifest=store.save(key,raw)
        class Backend:
            def read_native_context(self,job,token):return store.read(job,token)
        server=make_server(0,'unexposed-master-key',Backend());thread=threading.Thread(target=server.serve_forever,args=(.01,));thread.start()
        try:
            def get(token):
                connection=http.client.HTTPConnection('127.0.0.1',server.server_port)
                connection.request('GET','/v1/native-context/'+key,headers={'X-Dot-Context':token})
                response=connection.getresponse();result=(response.status,response.read());connection.close();return result
            self.assertEqual(get('wrong')[0],401)
            self.assertEqual(get(manifest['token']),(200,raw))
        finally:server.shutdown();server.server_close();thread.join();db.close()


class BootstrapTests(unittest.TestCase):
    def test_bootstrap_preserves_schema_structure_and_uses_scoped_hash_checked_local_fetch(self):
        tool={'name':'exec_command','description':'long '*1000,'parameters':{'type':'object','properties':{'cmd':{'type':'string','description':'read '*1000},'max_output_tokens':{'type':'integer'}},'required':['cmd'],'additionalProperties':False}}
        frame={'request_instructions':'Return client tool JSON.','response_bridge_id':'b'*32}
        manifest={'url':'http://127.0.0.1:8789/v1/native-context/'+'a'*64,'token':'c'*64,'sha256':'d'*64,'file':'.pipeline/nctx-test.json'}
        text=bootstrap(frame,manifest,tool,lambda x:json.dumps(x,separators=(',',':')))
        self.assertLess(len(text),6000)
        self.assertIn('sha256',text);self.assertIn('Exact context hash mismatch',text)
        self.assertIn('X-Dot-Context',text);self.assertNotIn('DOT_GATEWAY_KEY',text)
        first=json.loads(text.rsplit('\n',1)[1]);self.assertEqual(first['bridge_id'],'b'*32)
        self.assertEqual(first['tool_calls'][0]['name'],'exec_command')
        self.assertIn('node -e',first['tool_calls'][0]['arguments']['cmd'])


if __name__=='__main__':unittest.main()
