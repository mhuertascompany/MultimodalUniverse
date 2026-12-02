#!/usr/bin/env bash
# Run on your Mac. Downloads the published COSMOS2025 tables from VizieR mirrors.
set -euo pipefail
destination=/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb
ssh -o ConnectTimeout=30 rusty "mkdir -p '$destination/download' && cat > '$destination/download/download_cosmos2025_vizier.py'" <<'PYTHON'
#!/usr/bin/env python3
"""Export all six published COSMOS2025 tables as FITS from VizieR mirrors."""
import fcntl
import hashlib
import json
from pathlib import Path
import time
import urllib.error
import urllib.request

ROOT = Path('/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb')
DEST = ROOT / 'catalogs/COSMOS2025_VizieR_mirror'
LOG = ROOT / 'download'
TABLES = ('lephare', 'cigale', 'mlmorpho', 'phot', 'bplusd', 'seppaper')
MIRRORS = ('https://vizier.cfa.harvard.edu', 'https://vizier.idia.ac.za')
ROWS = 784016


def log(message):
    print(time.strftime('%Y-%m-%d %H:%M:%S'), message, flush=True)


def cards(stream):
    """Read one FITS header and return its keyword/value cards and byte length."""
    values = {}
    length = 0
    while True:
        block = stream.read(2880)
        if len(block) != 2880:
            raise ValueError('Truncated FITS header')
        length += 2880
        for offset in range(0, 2880, 80):
            card = block[offset:offset + 80]
            key = card[:8].decode('ascii', 'replace').strip()
            if key == 'END':
                return values, length
            if card[8:10] == b'= ':
                values[key] = card[10:30].decode('ascii', 'replace').strip()


def validate(path):
    size = path.stat().st_size
    if size % 2880:
        raise ValueError('FITS size is not a multiple of 2880')
    with path.open('rb') as stream:
        primary, _ = cards(stream)
        if primary.get('SIMPLE') != 'T':
            raise ValueError('Missing FITS primary header')
        extension, _ = cards(stream)
        if extension.get('XTENSION', '').strip("'") != 'BINTABLE':
            raise ValueError('Missing FITS binary table')
        if int(extension.get('NAXIS2', '-1')) != ROWS:
            raise ValueError('Unexpected catalog row count: ' + extension.get('NAXIS2', 'missing'))
        data_bytes = (int(extension['NAXIS1']) * ROWS + int(extension.get('PCOUNT', '0')))
        padded = (data_bytes + 2879) // 2880 * 2880
        if size < stream.tell() + padded:
            raise ValueError('Truncated FITS binary table')


def receipt(path, url):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    record = {'url': url, 'bytes': path.stat().st_size,
              'sha256': digest.hexdigest(),
              'completed_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    marker = path.with_name(path.name + '.complete.json')
    temporary = marker.with_name(marker.name + '.tmp')
    temporary.write_text(json.dumps(record, indent=2) + '\n')
    temporary.replace(marker)


def download(table):
    path = DEST / (table + '.fits')
    marker = path.with_name(path.name + '.complete.json')
    if path.exists():
        if marker.exists() and json.loads(marker.read_text())['bytes'] == path.stat().st_size:
            log('Already complete ' + path.name)
            return
        raise RuntimeError('Existing file lacks a matching receipt: ' + str(path))
    partial = path.with_name(path.name + '.part')
    for mirror in MIRRORS:
        url = (mirror + '/viz-bin/asu-binfits?-source=J/A%2BA/704/A339/' +
               table + '&-out.max=unlimited&-out.all')
        for attempt in range(1, 4):
            try:
                # VizieR exports are generated on demand and do not support resuming.
                request = urllib.request.Request(url, headers={
                    'User-Agent': 'COSMOS2025-archive-download/1.0',
                    'Accept-Encoding': 'identity'})
                with urllib.request.urlopen(request, timeout=600) as response:
                    if response.status != 200 or 'fits' not in response.headers.get('Content-Type', ''):
                        raise ValueError('Mirror did not return FITS')
                    with partial.open('wb') as stream:
                        while True:
                            chunk = response.read(8 * 1024 * 1024)
                            if not chunk:
                                break
                            stream.write(chunk)
                    length = response.headers.get('Content-Length')
                    if length is not None and partial.stat().st_size != int(length):
                        raise ValueError('Incomplete transfer')
                validate(partial)
                partial.replace(path)
                receipt(path, url)
                log('Completed ' + path.name + ' from ' + mirror)
                return
            except Exception as error:
                log('Retry ' + str(attempt) + ' ' + table + ' from ' + mirror + ': ' + str(error))
                if attempt < 3:
                    time.sleep(30 * attempt)
    raise RuntimeError('All mirrors failed for ' + table)


def main():
    DEST.mkdir(parents=True, exist_ok=True)
    with (LOG / 'download_cosmos2025_vizier.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (DEST / 'SOURCE_NOTES.txt').write_text(
            'Published COSMOS2025 catalog J/A+A/704/A339.\n'
            'FITS binary-table exports from the Harvard or IDIA VizieR mirrors.\n'
            'These are VizieR exports, not the original CDS fixed-width .dat files.\n'
            'Each table is checked for 784016 rows; SHA256 receipts are local.\n')
        failures = []
        for table in TABLES:
            try:
                download(table)
            except Exception as error:
                failures.append(str(error))
                log(str(error))
        (LOG / 'catalog_mirror_status.json').write_text(
            json.dumps({'complete': not failures, 'failures': failures}, indent=2) + '\n')
        if failures:
            raise SystemExit(1)
        log('Complete. All six published catalog tables verified.')


if __name__ == '__main__':
    main()
PYTHON
ssh -o ConnectTimeout=30 rusty "command -v python3 >/dev/null && setsid -f python3 -u '$destination/download/download_cosmos2025_vizier.py' >> '$destination/download/catalog_mirror.log' 2>&1 < /dev/null"
printf 'VizieR catalog download launched on Rusty. Check progress with\n'
printf "ssh rusty 'tail -n 20 %s/download/catalog_mirror.log'\n" "$destination"
