"""Owner-requested native Dot image generation, with verified room attachments."""
import base64
import hashlib
import http.client
import json
import re
import ssl
import time
from urllib.parse import urlsplit

from gateway import GatewayError, parse_request, invalid


def parse_responses(payload):
    from responses_adapter import to_chat
    from tool_bridge import BridgeError
    tools = payload.get('tools')
    if not isinstance(tools, list) or len(tools) != 1 or not isinstance(tools[0], dict) or tools[0].get('type') != 'image_generation':
        invalid('Use one native image_generation tool for an image response.')
    tool = tools[0]
    if set(tool) - {'type', 'output_format', 'background'} or tool.get('output_format', 'png') != 'png':
        invalid('Native image responses support PNG and background options.')
    background = tool.get('background', 'auto')
    if background not in ('auto', 'transparent', 'opaque'):
        invalid('Invalid native image background.')
    clone = {k: v for k, v in payload.items() if k not in ('tools', 'tool_choice')}
    try:
        chat, _ = to_chat(clone)
    except BridgeError as error:
        invalid(str(error), 'invalid_responses_request')
    chat['messages'].append({'role': 'user', 'content': 'Generate one actual PNG. Requested image background: ' + background})
    return parse_request(chat)


def parse(payload):
    if not isinstance(payload, dict):
        invalid('Expected an image generation request.')
    if set(payload) - {'model', 'prompt', 'n', 'response_format', 'images', 'background'}:
        invalid('Unsupported image generation fields.')
    if type(payload.get('n', 1)) is not int or payload.get('n', 1) != 1:
        invalid('Native image generation supports n=1.')
    if payload.get('response_format', 'b64_json') != 'b64_json':
        invalid('Use response_format=b64_json.')
    prompt = payload.get('prompt')
    if not isinstance(prompt, str) or not prompt.strip():
        invalid('Image prompt must be nonempty text.')
    background = payload.get('background', 'auto')
    if background not in ('auto', 'transparent', 'opaque'):
        invalid('Invalid image background.')
    images = payload.get('images', [])
    if not isinstance(images, list) or len(images) > 8:
        invalid('Use up to 8 inline reference images.')
    content = [{'type': 'text', 'text': prompt + '\nRequested image background: ' + background}]
    content += [{'type': 'image_url', 'image_url': image} for image in images]
    return parse_request({'model': payload.get('model'), 'messages': [{'role': 'user', 'content': content}]})


def generate(backend, request, job_id, session, track, deadline):
    from direct import token_identity, valid_id, HOST, PREFIX, MAX_IMAGE_JSON
    refs = backend.prepare_images(request.images, deadline) if request.images else {}
    frame = {'protocol': 'DOT_SESSION_IMAGE_V1', 'session': session or job_id,
             'generation': job_id, 'sequence': 1, 'input_digest': request.digest,
             'job_id': job_id, 'prompt': request.text, 'image_attachments': list(refs.values())}
    policy = (
        'NATIVE IMAGE JOB. This is an explicit client request to GENERATE/EDIT an image, '
        'not a client tool request. Create TWO actual fresh native children with no inherited '
        'parent history: worker generates the requested image; reviewer independently checks '
        'goal and scope. Worker is explicitly authorized to use image_gen.imagegen for this '
        'job and read supplied native image attachments. No other host actions or alternate '
        'backend. Make exactly ONE native imagegen call; transparent_background=true when '
        'requested. Do not replace generation with SVG, Python, screenshots or text. '
        'Deliver the actual generated PNG as a FILE ATTACHMENT in THIS parent Dot DM, '
        'using generatedImage/native file delivery. Relay the worker output, do not redraw. '
        'Final reply after the correlation marker must be JSON with status=created, '
        'worker_id and reviewer_id containing the REAL child IDs, and job_id. '
        'If generation or native attachment delivery is unavailable, state the actual reason. '
        'No execution of project commands, settings or permission changes.\n')
    raw = backend._ask_in_lane(policy + json.dumps(frame, ensure_ascii=False), track, deadline,
                               refs, capture_attachments=True)
    result = json.loads(raw)
    try:
        reply = json.loads(result['reply'])
        if reply.get('status') != 'created' or reply.get('job_id') != job_id:
            raise ValueError
        if not all(isinstance(reply.get(k), str) and reply[k].startswith('/root/') for k in ('worker_id', 'reviewer_id')):
            raise ValueError
        if reply['worker_id'] == reply['reviewer_id']:
            raise ValueError
        attachments = [a for a in result['attachments'] if a.get('mime_type') == 'image/png' and valid_id(a.get('file_id'))]
        if len(attachments) != 1:
            raise ValueError
    except (ValueError, TypeError, KeyError):
        raise GatewayError(502, 'native_image_not_delivered', 'Dot did not deliver exactly one native PNG with the requested job receipt; no image was invented.') from None
    token = backend.auth(min(deadline, time.monotonic()+15))
    account, users = token_identity(token)
    path, _, _ = backend.verify(lambda p: backend.request(token, account, deadline, p), users)
    if result['room_id'] != path.split('/')[-2]:
        raise GatewayError(502, 'native_image_room_mismatch', 'Image receipt belongs to another room.')
    file_id = attachments[0]['file_id']
    metadata = backend.request(token, account, deadline, path.rsplit('/', 1)[0] + '/files/' + file_id)
    if metadata.get('id') != file_id or metadata.get('mime_type') != 'image/png':
        raise GatewayError(502, 'native_image_file_mismatch', 'Native image metadata did not match the delivered PNG file.')
    url = urlsplit(metadata.get('download_url', ''))
    same_origin = url.netloc == HOST and not url.query and url.path.startswith(PREFIX + '/estuary/public_content/enc/')
    official_cdn = bool(re.fullmatch(r'[a-z0-9-]+\.oaiusercontent\.com', url.netloc))
    if url.scheme != 'https' or url.fragment or not (same_origin or official_cdn):
        raise GatewayError(502, 'native_image_download_unavailable', 'Native image file did not expose a supported official download route.')
    headers = {'Authorization': 'Bearer '+token, 'ChatGPT-Account-Id': account,
               'X-OpenAI-Expected-Account-Id': account, 'Accept': 'image/png'}
    remaining = min(30, deadline-time.monotonic())
    if remaining <= 0:
        raise GatewayError(504, 'native_image_download_timeout', 'Image was generated; download deadline expired. Do not regenerate automatically.')
    if same_origin:
        status, image = backend.transport('GET', url.path[len(PREFIX):], headers, None, remaining)
    else:
        # Signed official CDN link comes only from the verified room file API.
        # Never forward account credentials, follow redirects, or use proxies.
        connection = http.client.HTTPSConnection(url.hostname, timeout=remaining, context=ssl.create_default_context())
        try:
            connection.request('GET', url.path + ('?' + url.query if url.query else ''), headers={'Accept': 'image/png'})
            response = connection.getresponse()
            status, image = response.status, response.read(MAX_IMAGE_JSON+1)
        except (OSError, http.client.HTTPException):
            raise GatewayError(502, 'native_image_download_failed', 'Native image was generated but the official file download failed; do not regenerate automatically.') from None
        finally:
            connection.close()
    if status != 200 or len(image) > MAX_IMAGE_JSON or not image.startswith(b'\x89PNG\r\n\x1a\n'):
        raise GatewayError(502, 'native_image_invalid', 'The actual native attachment did not download as a bounded PNG.')
    receipt = {'provider': 'dot-native-image', 'job_id': job_id, 'room_id': result['room_id'],
               'message_id': result['message_id'], 'file_id': file_id, 'worker_id': reply['worker_id'],
               'reviewer_id': reply['reviewer_id'], 'sha256': hashlib.sha256(image).hexdigest(), 'bytes': len(image)}
    return {'created': int(time.time()), 'data': [{'b64_json': base64.b64encode(image).decode()}], 'native_receipt': receipt}
