#!/usr/bin/env bash
# Run on your Mac. Reconstructs the published COSMOS2025 phot table on Rusty.
set -euo pipefail
destination=/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb
ssh -o ConnectTimeout=30 rusty "mkdir -p '$destination/download' && cat > '$destination/download/download_cosmos2025_phot.py'" <<'PYTHON'
#!/usr/bin/env python3
"""Download VizieR phot rows in bounded ranges and merge them into one FITS table."""
import fcntl
import hashlib
import json
from pathlib import Path
import shutil
import struct
import time
import urllib.request

ROOT = Path('/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb')
DEST = ROOT / 'catalogs/COSMOS2025_VizieR_mirror'
CHUNKS = DEST / 'phot_chunks'
FINAL = DEST / 'phot.fits'
ROWS = 784016
STEP = 20000
MIRRORS = ('https://vizier.cfa.harvard.edu', 'https://vizier.idia.ac.za')


def log(message):
    print(time.strftime('%Y-%m-%d %H:%M:%S'), message, flush=True)


def read_header(stream):
    raw = bytearray()
    values = {}
    while True:
        block = stream.read(2880)
        if len(block) != 2880:
            raise ValueError('Truncated FITS header')
        raw.extend(block)
        for offset in range(0, 2880, 80):
            card = block[offset:offset + 80]
            key = card[:8].decode('ascii', 'replace').strip()
            if key == 'END':
                return bytes(raw), values
            if card[8:10] == b'= ':
                values[key] = card[10:30].decode('ascii', 'replace').strip().strip("'").strip()


def inspect(path, first, last):
    with path.open('rb') as stream:
        primary_raw, primary = read_header(stream)
        extension_raw, extension = read_header(stream)
        if primary.get('SIMPLE') != 'T' or extension.get('XTENSION') != 'BINTABLE':
            raise ValueError('Not a FITS binary table')
        rows = int(extension['NAXIS2'])
        width = int(extension['NAXIS1'])
        if rows != last - first + 1 or int(extension['PCOUNT']) != 0:
            raise ValueError('Unexpected FITS rows or heap size')
        if extension.get('TTYPE1') != 'recno' or extension.get('TFORM1') != 'J':
            raise ValueError('Missing record-number column')
        data_start = stream.tell()
        data_size = rows * width
        expected_size = data_start + (data_size + 2879) // 2880 * 2880
        if path.stat().st_size != expected_size:
            raise ValueError('Incomplete FITS data')
        first_id = struct.unpack('>i', stream.read(4))[0]
        stream.seek(data_start + (rows - 1) * width)
        last_id = struct.unpack('>i', stream.read(4))[0]
        if (first_id, last_id) != (first, last):
            raise ValueError('Record range mismatch: ' + str((first_id, last_id)))
        schema = tuple((key, value) for key, value in extension.items()
                       if key.startswith(('TTYPE', 'TFORM', 'TUNIT', 'TNULL', 'TDIM', 'TZERO', 'TSCAL')))
        return primary_raw, extension_raw, data_start, data_size, width, schema


def query_url(mirror, first, last):
    return (mirror + '/viz-bin/asu-binfits?-source=J/A%2BA/704/A339/phot&'
            '-out.max=unlimited&-out.all&recno=' + str(first) + '..' + str(last))


def fetch(first, last):
    path = CHUNKS / ('phot_%06d_%06d.fits' % (first, last))
    if path.exists():
        inspect(path, first, last)
        return path
    if first == 1 and last == STEP:
        probe = ROOT / 'download/phot_probe_20000.fits'
        if probe.exists():
            inspect(probe, first, last)
            probe.replace(path)
            log('Accepted checked first chunk from probe')
            return path
    part = path.with_name(path.name + '.part')
    for mirror in MIRRORS:
        url = query_url(mirror, first, last)
        for attempt in range(1, 4):
            try:
                request = urllib.request.Request(url, headers={
                    'User-Agent': 'COSMOS2025-phot-range-download/1.0',
                    'Accept-Encoding': 'identity'})
                with urllib.request.urlopen(request, timeout=180) as response:
                    if response.status != 200 or 'fits' not in response.headers.get('Content-Type', ''):
                        raise ValueError('Mirror did not return FITS')
                    with part.open('wb') as stream:
                        shutil.copyfileobj(response, stream, 1024 * 1024)
                    length = response.headers.get('Content-Length')
                    if length is not None and part.stat().st_size != int(length):
                        raise ValueError('Incomplete transfer')
                inspect(part, first, last)
                part.replace(path)
                log('Completed rows %d-%d from %s' % (first, last, mirror))
                return path
            except Exception as error:
                log('Retry %d rows %d-%d from %s: %s' %
                    (attempt, first, last, mirror, error))
                if attempt < 3:
                    time.sleep(20 * attempt)
    raise RuntimeError('All mirrors failed for rows %d-%d' % (first, last))


def patched_header(raw):
    header = bytearray(raw)
    for offset in range(0, len(header), 80):
        if header[offset:offset + 8] == b'NAXIS2  ':
            header[offset + 10:offset + 30] = ('%20d' % ROWS).encode('ascii')
            return bytes(header)
    raise ValueError('Missing NAXIS2 card')


def merge(parts):
    first_info = inspect(parts[0][2], parts[0][0], parts[0][1])
    primary_raw, extension_raw, _, _, width, schema = first_info
    temporary = FINAL.with_name(FINAL.name + '.assembling')
    with temporary.open('wb') as output:
        output.write(primary_raw)
        output.write(patched_header(extension_raw))
        for first, last, path in parts:
            _, _, data_start, data_size, part_width, part_schema = inspect(path, first, last)
            if part_width != width or part_schema != schema:
                raise ValueError('FITS schema changed in ' + path.name)
            with path.open('rb') as source:
                source.seek(data_start)
                remaining = data_size
                while remaining:
                    chunk = source.read(min(8 * 1024 * 1024, remaining))
                    if not chunk:
                        raise ValueError('Truncated chunk: ' + path.name)
                    output.write(chunk)
                    remaining -= len(chunk)
        output.write(b'\0' * (-output.tell() % 2880))
    inspect(temporary, 1, ROWS)
    digest = hashlib.sha256()
    with temporary.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    temporary.replace(FINAL)
    record = {'source': 'VizieR J/A+A/704/A339/phot',
              'query': 'asu-binfits -out.all recno ranges of 20000',
              'rows': ROWS, 'chunks': len(parts), 'bytes': FINAL.stat().st_size,
              'sha256': digest.hexdigest(),
              'completed_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    marker = FINAL.with_name(FINAL.name + '.complete.json')
    marker.write_text(json.dumps(record, indent=2) + '\n')
    log('Complete: ' + str(FINAL) + ' (' + str(ROWS) + ' rows)')


def main():
    CHUNKS.mkdir(parents=True, exist_ok=True)
    with (ROOT / 'download/download_cosmos2025_phot.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if FINAL.exists():
            inspect(FINAL, 1, ROWS)
            log('Already complete: ' + str(FINAL))
            return
        parts = []
        for first in range(1, ROWS + 1, STEP):
            last = min(first + STEP - 1, ROWS)
            parts.append((first, last, fetch(first, last)))
        log('Merging %d checked FITS chunks' % len(parts))
        merge(parts)


if __name__ == '__main__':
    main()
PYTHON
ssh -o ConnectTimeout=30 rusty "command -v python3 >/dev/null && setsid -f python3 -u '$destination/download/download_cosmos2025_phot.py' >> '$destination/download/phot_chunks.log' 2>&1 < /dev/null"
printf 'COSMOS2025 phot download launched on Rusty. Check progress with\n'
printf "ssh rusty 'tail -n 20 %s/download/phot_chunks.log'\n" "$destination"
