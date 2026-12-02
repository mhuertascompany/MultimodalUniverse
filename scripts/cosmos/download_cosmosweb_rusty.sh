#!/usr/bin/env bash
# Run on your Mac. Requires the existing 'rusty' SSH configuration.
set -euo pipefail
destination=/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb
ssh -o ConnectTimeout=30 rusty "mkdir -p '$destination/download' && cat > '$destination/download/download_cosmosweb.py'" <<'PYTHON'
#!/usr/bin/env python3
"""Download IRSA NIRCam v0.8 and the six published CDS COSMOS2025 tables.

Images include both 30mas and 60mas, SCI, ERR, and WHT, all four filters,
and all twenty tiles. CDS tables are the published edition, predating v1.1.
Completed files have a SHA256 receipt. Interrupted downloads use .part files.
"""
import concurrent.futures
import fcntl
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path('/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb')
IMAGES = 'https://irsa.ipac.caltech.edu/data/COSMOS/images/COSMOS-Web_Jan24/NIRCam/v0.8/sci_mosaics/'
CDS = 'https://cdsarc.cds.unistra.fr/ftp/J/A+A/704/A339/'
TABLES = ('phot', 'lephare', 'seppaper', 'cigale', 'mlmorpho', 'bplusd')


def log(message):
    print(time.strftime('%Y-%m-%d %H:%M:%S'), message, flush=True)


def request(url, headers=None):
    return urllib.request.urlopen(urllib.request.Request(
        url, headers={'User-Agent': 'COSMOSWeb-archive-download/1.0',
                      'Accept-Encoding': 'identity', **(headers or {})}), timeout=120)


def validate(path, filename):
    if filename.endswith('.fits'):
        with path.open('rb') as stream:
            if stream.read(9) != b'SIMPLE  =':
                raise ValueError('Missing FITS SIMPLE header')
        if path.stat().st_size % 2880:
            raise ValueError('FITS size is not a multiple of 2880')
    elif filename.endswith('.dat.gz'):
        # Reading the complete stream verifies the gzip CRC and table row count.
        with gzip.open(path, 'rb') as stream:
            count = sum(1 for line in stream if line.strip())
        if count != 784016:
            raise ValueError('Unexpected catalog row count: ' + str(count))
    elif filename.endswith('.dat'):
        with path.open('rb') as stream:
            count = sum(1 for line in stream if line.strip())
        if count != 784016:
            raise ValueError('Unexpected catalog row count: ' + str(count))


def receipt(path, url, final_path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    record = {'url': url, 'bytes': path.stat().st_size,
              'sha256': digest.hexdigest(), 'completed_utc': time.strftime(
                  '%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    marker = final_path.with_name(final_path.name + '.complete.json')
    temporary = marker.with_name(marker.name + '.tmp')
    temporary.write_text(json.dumps(record, indent=2) + '\n')
    temporary.replace(marker)


def download(url, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    marker = path.with_name(path.name + '.complete.json')
    if path.exists():
        if marker.exists():
            record = json.loads(marker.read_text())
            if record['url'] == url and record['bytes'] == path.stat().st_size:
                return
        raise RuntimeError('Existing file lacks a matching completion receipt: ' + str(path))
    partial = path.with_name(path.name + '.part')
    for attempt in range(1, 11):
        try:
            offset = partial.stat().st_size if partial.exists() else 0
            headers = {'Range': 'bytes=' + str(offset) + '-'} if offset else {}
            try:
                response = request(url, headers)
            except urllib.error.HTTPError as error:
                # A fully received .part can remain after a lost connection.
                total = error.headers.get('Content-Range', '')
                if error.code == 416 and total == 'bytes */' + str(offset):
                    validate(partial, path.name)
                    receipt(partial, url, path)
                    partial.replace(path)
                    return
                raise
            with response:
                append = response.status == 206 and offset > 0
                if response.status == 206:
                    content_range = response.headers.get('Content-Range', '')
                    match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)', content_range)
                    if not match or int(match[1]) != offset:
                        raise ValueError('Invalid Content-Range: ' + content_range)
                    expected = int(match[3])
                else:
                    length = response.headers.get('Content-Length')
                    if length is None:
                        raise ValueError('Server omitted Content-Length')
                    expected = int(length)
                with partial.open('ab' if append else 'wb') as stream:
                    shutil.copyfileobj(response, stream, 1024 * 1024)
                if partial.stat().st_size != expected:
                    raise ValueError('Incomplete transfer')
            try:
                validate(partial, path.name)
            except ValueError:
                partial.unlink()
                raise
            receipt(partial, url, path)
            partial.replace(path)
            log('Completed ' + path.name)
            return
        except urllib.error.HTTPError as error:
            if error.code in (404, 410):
                raise
            log('Retry ' + str(attempt) + ' ' + path.name + ' ' + str(error))
        except Exception as error:
            log('Retry ' + str(attempt) + ' ' + path.name + ' ' + str(error))
        if attempt < 10:
            time.sleep(min(30 * attempt, 180))
    raise RuntimeError('Download exhausted retries: ' + url)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    lock = (ROOT / 'download/download.lock').open('w')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    image_dir = ROOT / 'NIRCam/v0.8'
    catalog_dir = ROOT / 'catalogs/COSMOS2025_CDS_published'
    (ROOT / 'download/SOURCE_NOTES.txt').write_text(
        'NIRCam v0.8 from IRSA, both pixel scales and SCI/ERR/WHT.\n'
        'Catalogs from CDS J/A+A/704/A339, published COSMOS2025 edition.\n'
        'CDS predates the May 2026 catalog v1.1 corrections and Galight table.\n'
        'Catalog column names and format follow the CDS ReadMe.\n'
        'MIRI is archived as v0.7 and is outside this NIRCam v0.8 download.\n'
        'SHA256 receipts are local transfer records, not publisher checksums.\n')
    # Start the reachable IRSA transfers before attempting the CDS catalog.
    failures = []
    try:
        with request(IMAGES) as response:
            listing = response.read().decode('utf-8')
        pattern = r'mosaic_nircam_f(?:115|150|277|444)w_COSMOS-Web_(?:30|60)mas_[AB](?:10|[1-9])_v0_8_(?:sci|err|wht)\.fits'
        names = sorted(set(re.findall(pattern, listing)))
        if len(names) != 480:
            raise RuntimeError('Expected 480 NIRCam files, found ' + str(len(names)))
        (ROOT / 'download/image_urls.txt').write_text(
            ''.join(IMAGES + name + '\n' for name in names))
        log('Downloading 480 NIRCam files with eight concurrent transfers')
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futures = {pool.submit(download, IMAGES + name, image_dir / name): name
                       for name in names}
            for future in concurrent.futures.as_completed(futures):
                try:
                    future.result()
                except Exception as error:
                    failures.append(futures[future] + ': ' + str(error))
                    log(failures[-1])
    except Exception as error:
        failures.append('Images: ' + str(error))
    try:
        download(CDS + 'ReadMe', catalog_dir / 'ReadMe')
    except Exception as error:
        failures.append('Catalog ReadMe: ' + str(error))
    for table in TABLES:
        try:
            try:
                download(CDS + table + '.dat.gz', catalog_dir / (table + '.dat.gz'))
            except urllib.error.HTTPError as error:
                if error.code not in (404, 410):
                    raise
                download(CDS + table + '.dat', catalog_dir / (table + '.dat'))
        except Exception as error:
            failures.append('Catalog ' + table + ': ' + str(error))
            log(failures[-1])
    report = ROOT / 'download/status.json'
    report.write_text(json.dumps({'complete': not failures, 'failures': failures}, indent=2) + '\n')
    if failures:
        log('Incomplete. See ' + str(report) + '. Rerun the launcher to resume.')
        raise SystemExit(1)
    log('Complete. All 480 images and all six catalog tables verified.')


if __name__ == '__main__':
    main()
PYTHON
ssh -o ConnectTimeout=30 rusty "command -v python3 >/dev/null && setsid -f python3 -u '$destination/download/download_cosmosweb.py' >> '$destination/download/download.log' 2>&1 < /dev/null"
printf 'Download launched on Rusty. Check progress with\n'
printf "ssh rusty 'tail -n 20 %s/download/download.log'\n" "$destination"
