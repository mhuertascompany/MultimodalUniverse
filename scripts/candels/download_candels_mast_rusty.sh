#!/usr/bin/env bash
# Run on a machine with an SSH alias named rusty. Re-running resumes the transfer.
set -euo pipefail

destination=/mnt/ceph/users/polymathic/external_data/astro/CANDELS
ssh -o ConnectTimeout=30 rusty "mkdir -p '$destination/download' && cat > '$destination/download/download_candels.py'" <<'PYTHON'
#!/usr/bin/env python3
"""Mirror the complete public MAST CANDELS HLSP tree onto Rusty.

Includes five fields, published catalogs, combined mosaics, and epoch mosaics.
The archive manifest is cached; reruns resume .part files and skip verified files.
"""

import concurrent.futures
import fcntl
import hashlib
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = 'https://archive.stsci.edu/hlsps/candels/'
ROOT = Path('/mnt/ceph/users/polymathic/external_data/astro/CANDELS')
META = ROOT / 'download'
FIELDS = {'cosmos', 'egs', 'goods-n', 'goods-s', 'uds'}
WORKERS = 6
CHUNK = 4 * 1024 * 1024


def log(message):
    print(time.strftime('%Y-%m-%d %H:%M:%S'), message, flush=True)


def atomic_json(path, value):
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def request(url, method='GET', headers=None):
    return urllib.request.urlopen(urllib.request.Request(
        url, method=method, headers={
            'User-Agent': 'CANDELS-MAST-mirror/1.0',
            'Accept-Encoding': 'identity', **(headers or {})}), timeout=120)


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.hrefs = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == 'a':
            self.hrefs.extend(value for key, value in attrs if key == 'href')


def discover():
    queue = ['']
    seen = set()
    paths = set()
    while queue:
        directory = queue.pop()
        if directory in seen:
            continue
        seen.add(directory)
        with request(BASE + directory) as response:
            parser = Links()
            parser.feed(response.read().decode('utf-8', 'replace'))
        for href in parser.hrefs:
            if not href or href.startswith(('?', '#', '/')):
                continue
            child = urllib.parse.unquote(href.split('?', 1)[0].split('#', 1)[0])
            if child in ('.', '..', './', '../') or '/' in child.rstrip('/'):
                continue
            relative = directory + child
            if child.endswith('/'):
                queue.append(relative)
            elif relative and not relative.endswith('/'):
                paths.add(relative)
    root_files = {p for p in paths if '/' not in p}
    if not root_files or any(not p.lower().endswith(('.txt', '.pdf')) for p in root_files):
        raise RuntimeError('Unexpected top-level archive entries: ' + str(root_files))
    if {p.split('/')[0] for p in paths if '/' in p} != FIELDS:
        raise RuntimeError('Archive listing does not include all five fields')
    if len(paths) < 1700 or not any('/catalogs/' in p for p in paths):
        raise RuntimeError('Archive listing looks incomplete: ' + str(len(paths)))
    log('Discovered ' + str(len(paths)) + ' files in ' + str(len(seen)) + ' directories')
    return sorted(paths)


def probe(path):
    with request(BASE + urllib.parse.quote(path, safe='/'), method='HEAD') as response:
        length = response.headers.get('Content-Length')
        if response.status != 200 or length is None:
            raise RuntimeError('Cannot determine source size: ' + path)
        return {'path': path, 'bytes': int(length),
                'etag': response.headers.get('ETag'),
                'last_modified': response.headers.get('Last-Modified'),
                'accept_ranges': response.headers.get('Accept-Ranges') == 'bytes'}


def manifest():
    target = META / 'manifest.json'
    if target.exists():
        records = json.loads(target.read_text())
        log('Loaded cached manifest with ' + str(len(records)) + ' files')
        return records
    paths = discover()
    log('Probing source sizes and resume support')
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        records = list(pool.map(probe, paths))
    if not all(record['accept_ranges'] for record in records):
        raise RuntimeError('Some source files do not support HTTP byte ranges')
    atomic_json(target, records)
    (META / 'urls.txt').write_text(''.join(BASE + urllib.parse.quote(
        record['path'], safe='/') + '\n' for record in records))
    log('Manifest: ' + str(len(records)) + ' files, ' + str(sum(
        record['bytes'] for record in records)) + ' bytes')
    return records


def priority(record):
    path = record['path']
    if '/catalogs/' in path:
        return (0, path)
    if '/v1.0/' in path:
        return (1, path)
    if '/v0.5/' in path:
        return (2, path)
    return (3, path)


def validate(path, record):
    size = path.stat().st_size
    if size != record['bytes']:
        raise ValueError('Size mismatch: ' + str(size) + ' != ' + str(record['bytes']))
    name = path.name.lower()
    with path.open('rb') as stream:
        magic = stream.read(9)
    if name.endswith('.fits'):
        if magic != b'SIMPLE  =':
            raise ValueError('Missing FITS SIMPLE header')
        if size % 2880:
            raise ValueError('FITS size is not a multiple of 2880')
    elif name.endswith('.pdf') and not magic.startswith(b'%PDF-'):
        raise ValueError('Missing PDF header')
    elif name.endswith('.gz') and not magic.startswith(b'\x1f\x8b'):
        raise ValueError('Missing gzip header')
    elif name.endswith('.tar') and size < 512:
        raise ValueError('Invalid tar size')


def complete(path, record):
    marker = path.with_name(path.name + '.complete.json')
    if not path.exists() or not marker.exists():
        return False
    receipt = json.loads(marker.read_text())
    return (receipt.get('url') == BASE + urllib.parse.quote(record['path'], safe='/')
            and receipt.get('bytes') == record['bytes']
            and path.stat().st_size == record['bytes'])


def finalize(partial, path, record):
    validate(partial, record)
    digest = hashlib.sha256()
    with partial.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    marker = path.with_name(path.name + '.complete.json')
    atomic_json(marker, {
        'url': BASE + urllib.parse.quote(record['path'], safe='/'),
        'bytes': record['bytes'], 'source_etag': record['etag'],
        'sha256': digest.hexdigest(),
        'completed_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'note': 'SHA256 is a local transfer receipt, not a publisher checksum.'})
    partial.replace(path)


def download(record):
    path = ROOT / record['path']
    path.parent.mkdir(parents=True, exist_ok=True)
    if complete(path, record):
        return 'skipped'
    if path.exists():
        raise RuntimeError('Existing file has no matching completion receipt: ' + str(path))
    partial = path.with_name(path.name + '.part')
    url = BASE + urllib.parse.quote(record['path'], safe='/')
    for attempt in range(1, 11):
        try:
            offset = partial.stat().st_size if partial.exists() else 0
            if offset > record['bytes']:
                raise RuntimeError('Partial file exceeds source size: ' + str(partial))
            if offset == record['bytes']:
                finalize(partial, path, record)
                log('Completed ' + record['path'])
                return 'downloaded'
            headers = {'Range': 'bytes=' + str(offset) + '-'} if offset else {}
            if offset and record['etag']:
                headers['If-Range'] = record['etag']
            with request(url, headers=headers) as response:
                if offset and response.status == 206:
                    match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',
                                         response.headers.get('Content-Range', ''))
                    if not match or int(match[1]) != offset or int(match[3]) != record['bytes']:
                        raise ValueError('Unexpected Content-Range for ' + record['path'])
                    mode = 'ab'
                elif response.status == 200:
                    if int(response.headers.get('Content-Length', '-1')) != record['bytes']:
                        raise ValueError('Source file size changed: ' + record['path'])
                    mode = 'wb'
                else:
                    raise ValueError('Unexpected HTTP status: ' + str(response.status))
                with partial.open(mode) as stream:
                    while True:
                        chunk = response.read(CHUNK)
                        if not chunk:
                            break
                        stream.write(chunk)
            if partial.stat().st_size != record['bytes']:
                raise ValueError('Transfer interrupted before expected size')
            finalize(partial, path, record)
            log('Completed ' + record['path'])
            return 'downloaded'
        except Exception as error:
            log('Retry ' + str(attempt) + ' ' + record['path'] + ': ' + str(error))
            if isinstance(error, urllib.error.HTTPError) and error.code in (404, 410):
                break
            if attempt < 10:
                time.sleep(min(15 * attempt, 120))
    raise RuntimeError('Transfer failed after retries: ' + record['path'])


def main():
    META.mkdir(parents=True, exist_ok=True)
    with (META / 'download.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (META / 'SOURCE_NOTES.txt').write_text(
            'Official MAST CANDELS HLSP: ' + BASE + '\n'
            'Includes all five public field trees, published catalogs, combined and epoch mosaics.\n'
            'Manifest is a snapshot of the MAST directory listing at launch.\n'
            'Raw HST exposures and separate HLSP programs are outside this archive tree.\n'
            'SHA256 receipts are local transfer records, not publisher checksums.\n')
        records = sorted(manifest(), key=priority)
        pending = [record for record in records if not complete(ROOT / record['path'], record)]
        log(str(len(pending)) + ' files pending; ' + str(len(records) - len(pending)) + ' already complete')
        failures = []
        counts = {'downloaded': 0, 'skipped': 0}
        status_path = META / 'status.json'
        atomic_json(status_path, {'complete': False, 'total_files': len(records),
                                  'pending_files': len(pending), 'failures': []})
        with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {pool.submit(download, record): record for record in pending}
            for future in concurrent.futures.as_completed(futures):
                record = futures[future]
                try:
                    counts[future.result()] += 1
                except Exception as error:
                    failures.append(record['path'] + ': ' + str(error))
                    log('FAILED ' + failures[-1])
                atomic_json(status_path, {
                    'complete': False, 'total_files': len(records),
                    'downloaded_this_run': counts['downloaded'],
                    'skipped_this_run': counts['skipped'],
                    'remaining_this_run': len(pending) - sum(counts.values()) - len(failures),
                    'failures': failures})
        atomic_json(status_path, {
            'complete': not failures, 'total_files': len(records),
            'downloaded_this_run': counts['downloaded'],
            'previously_complete': len(records) - len(pending),
            'failures': failures})
        if failures:
            log('Incomplete: ' + str(len(failures)) + ' files failed. Rerun launcher to resume.')
            raise SystemExit(1)
        log('Complete: ' + str(len(records)) + ' MAST CANDELS files verified.')


if __name__ == '__main__':
    main()
PYTHON
ssh -o ConnectTimeout=30 rusty "command -v python3 >/dev/null && setsid -f python3 -u '$destination/download/download_candels.py' >> '$destination/download/download.log' 2>&1 < /dev/null"
printf 'CANDELS download launched on Rusty. Check progress with:\n'
printf "ssh rusty 'tail -n 20 %s/download/download.log'\n" "$destination"
