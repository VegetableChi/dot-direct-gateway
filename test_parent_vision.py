import json
import threading
import unittest

from gateway import make_server
import test_gateway as gateway_fixtures
from test_media import PNG,URL


class VisionBackend:
    def __init__(self):self.calls=0;self.inputs=None
    def prepare_images(self,images,deadline):
        self.inputs=images
        return {sha:{'file_id':'native-file-'+sha,'sha256':sha} for sha in images}
    def ask_parent_vision(self,text,track,deadline,refs):
        self.calls+=1
        assert 'PARENT VISION ONLY' in text
        assert len(refs)==1
        assert next(iter(self.inputs.values())).data==PNG
        frame=json.loads(text.rsplit('\n',1)[1])
        assert frame['protocol']=='DOT_SESSION_PARENT_VISION_V1'
        track('sending');track('sent_waiting')
        return '{"visible":"actual pixel evidence"}'


class ParentVisionTests(unittest.TestCase):
    request=gateway_fixtures.GatewayTest.request
    close=gateway_fixtures.GatewayTest.close
    def setUp(self):
        self.backend=VisionBackend()
        self.server=make_server(0,'test-local-key-123',self.backend)
        self.thread=threading.Thread(target=self.server.serve_forever,args=(.01,));self.thread.start()
        self.addCleanup(self.close)

    def test_explicit_read_only_route_sees_original_pixels_and_replays_without_child_creation(self):
        payload={'model':'dot','messages':[{'role':'user','content':[{'type':'text','text':'Inspect actual pixels only.'},{'type':'image_url','image_url':{'url':URL}}]}]}
        headers={'X-Dot-Route':'parent-vision'}
        first=self.request(payload=payload,key='vision-key',headers=headers)
        self.assertEqual(first[0],200,first)
        self.assertEqual(first[1]['choices'][0]['message']['content'],'{"visible":"actual pixel evidence"}')
        self.assertEqual(self.request(payload=payload,key='vision-key',headers=headers),first)
        self.assertEqual(self.backend.calls,1)

    def test_plain_text_cannot_accidentally_use_image_only_route(self):
        self.assertEqual(self.request(headers={'X-Dot-Route':'parent-vision'})[0],400)
        self.assertEqual(self.backend.calls,0)


if __name__=='__main__':unittest.main()
