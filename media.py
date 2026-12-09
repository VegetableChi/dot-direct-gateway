"""Bounded inline image parsing and native-room file-reference caching."""
import base64
import binascii
from dataclasses import dataclass
import hashlib
import json
import re
import sqlite3

MAX_IMAGE_BYTES = 20 * 1024 * 1024
IMAGE_MARKER = re.compile(r'\[\[DOT_IMAGE:([a-f0-9]{64})\]\]')
MIMES = {'image/png': '.png', 'image/jpeg': '.jpg', 'image/webp': '.webp', 'image/gif': '.gif'}


@dataclass(frozen=True)
class ImageBlob:
    digest: str
    mime: str
    data: bytes

    @property
    def name(self):
        return 'gateway-image-' + self.digest[:20] + MIMES[self.mime]


def image_part(part, images):
    if part.get('type') == 'image':
        source = part.get('source') or {}
        if not isinstance(source, dict) or source.get('type') != 'base64':
            raise ValueError('Image sources must contain inline base64 data.')
        mime, encoded = source.get('media_type'), source.get('data')
    else:
        source = part.get('image_url', part.get('url'))
        url = source.get('url') if isinstance(source, dict) else source
        if not isinstance(url, str):
            raise ValueError('Image URL must be an inline data URL.')
        match = re.fullmatch(r'data:(image/[A-Za-z0-9.+-]+);base64,([A-Za-z0-9+/=\r\n]+)', url)
        if not match:
            raise ValueError('Paste/upload the image as inline data; external image URLs are not fetched.')
        mime, encoded = match.groups()
    mime = 'image/jpeg' if mime == 'image/jpg' else mime
    if mime not in MIMES or not isinstance(encoded, str):
        raise ValueError('Supported images are PNG, JPEG, WebP and GIF.')
    if len(encoded) > (MAX_IMAGE_BYTES * 4 // 3) + 16:
        raise ValueError('Image data exceeds 20 MiB.')
    try:
        data = base64.b64decode(encoded.replace('\r', '').replace('\n', ''), validate=True)
    except (ValueError, binascii.Error):
        raise ValueError('Invalid image base64 data.') from None
    magic_ok = {'image/png': data.startswith(b'\x89PNG\r\n\x1a\n'),
                'image/jpeg': data.startswith(b'\xff\xd8\xff'),
                'image/gif': data[:6] in (b'GIF87a', b'GIF89a'),
                'image/webp': data.startswith(b'RIFF') and data[8:12] == b'WEBP'}[mime]
    if not magic_ok or not data:
        raise ValueError('Image bytes do not match the declared format.')
    digest = hashlib.sha256(data).hexdigest()
    if digest not in images:
        if sum(len(image.data) for image in images.values()) + len(data) > MAX_IMAGE_BYTES:
            raise ValueError('Combined image data exceeds 20 MiB.')
        images[digest] = ImageBlob(digest, mime, data)
    return '[[DOT_IMAGE:' + digest + ']]'


def normalize_parts(parts, images):
    result = []
    for part in parts:
        if not isinstance(part, dict):
            raise ValueError('Invalid message content part.')
        kind = part.get('type')
        if kind == 'text' and isinstance(part.get('text'), str):
            result.append(part['text'])
        elif kind in ('image_url', 'image'):
            result.append('\n' + image_part(part, images) + '\n')
        else:
            raise ValueError('Unsupported content part; expected text or image.')
    return ''.join(result)


def referenced_images(messages, images):
    wanted = {sha for message in messages for sha in IMAGE_MARKER.findall(message.get('content') or '')}
    return {sha: image for sha, image in images.items() if sha in wanted}


class ImageCache:
    def __init__(self, path):
        self.db = sqlite3.connect(str(path), timeout=3)
        self.db.execute('''CREATE TABLE IF NOT EXISTS images (
            account TEXT NOT NULL, room TEXT NOT NULL, digest TEXT NOT NULL, ref TEXT NOT NULL,
            PRIMARY KEY(account,room,digest))''')

    def get(self, account, room, digest):
        row = self.db.execute('SELECT ref FROM images WHERE account=? AND room=? AND digest=?',
                              (account, room, digest)).fetchone()
        return json.loads(row[0]) if row else None

    def put(self, account, room, digest, ref):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO images VALUES (?,?,?,?)',
                            (account, room, digest, json.dumps(ref)))

    def close(self):
        self.db.close()
