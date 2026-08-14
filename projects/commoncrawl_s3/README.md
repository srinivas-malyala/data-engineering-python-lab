# Common Crawl S3 WET Streamer

## Purpose

`src/commoncrawl_s3/main.py` uses Boto3 to:

1. retrieve `s3://commoncrawl/crawl-data/CC-MAIN-2022-05/wet.paths.gz`;
2. decompress that manifest directly from the S3 response body;
3. read its first line without writing the manifest to disk;
4. interpret that line as the first WET object key;
5. download the WET gzip archive into `downloads/`;
6. decompress the local archive incrementally;
7. write every text line to standard output.

The final WET archive is intentionally downloaded to disk. The initial
`wet.paths.gz` manifest is never written to disk.

## Installation

From the `commoncrawl_s3/` project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

Boto3 and Botocore are installed through the project dependencies.

## AWS authentication

Common Crawl data requires no special IAM permission grant. However, Common
Crawl's current access guidance states that S3 API requests from outside AWS
must be authenticated. Boto3 therefore uses its normal AWS credential provider
chain by default.

Configure any valid AWS identity through one of Boto3's standard methods, such
as:

```bash
aws configure
```

or environment variables:

```bash
export AWS_ACCESS_KEY_ID="..."
export AWS_SECRET_ACCESS_KEY="..."
export AWS_SESSION_TOKEN="..."  # only for temporary credentials
```

Do not put credentials in source code, configuration committed to the
repository, terminal output, or documentation.

Older examples commonly use anonymous access. The CLI retains that mode:

```bash
python -m commoncrawl_s3 --unsigned
```

At the time of implementation, a live unsigned `GetObject` request returned
`AccessDenied`. Use normal signed Boto3 access unless the service policy in your
execution environment permits anonymous S3 requests.

## Usage

Run the complete workflow:

```bash
python -m commoncrawl_s3
```

The command can print a very large amount of WET text. To preserve it while
keeping diagnostic messages visible in the terminal:

```bash
python -m commoncrawl_s3 > commoncrawl-wet.txt
```

WET content goes to stdout. Discovery, download, and final line-count messages
go to stderr, so they do not contaminate redirected crawl content.

## Command-line reference

```text
usage: commoncrawl_s3 [-h] [--bucket BUCKET]
                         [--manifest-key MANIFEST_KEY]
                         [--output-dir OUTPUT_DIR] [--unsigned]
```

### Defaults

| Option | Default |
| --- | --- |
| `--bucket` | `commoncrawl` |
| `--manifest-key` | `crawl-data/CC-MAIN-2022-05/wet.paths.gz` |
| `--output-dir` | `downloads` |
| `--unsigned` | disabled |

### Custom manifest

```bash
python -m commoncrawl_s3 \
  --bucket commoncrawl \
  --manifest-key crawl-data/CC-MAIN-2022-05/wet.paths.gz \
  --output-dir downloads
```

### Exit codes

| Code | Meaning |
| ---: | --- |
| `0` | Manifest lookup, WET download, decompression, and printing succeeded. |
| `1` | An S3, gzip, filesystem, or manifest-format failure occurred. |
| `2` | Command-line arguments were invalid. |

## Memory and disk behavior

### Initial manifest

The manifest is retrieved with:

```python
s3_client.get_object(Bucket=bucket, Key=manifest_key)
```

Its `StreamingBody` is passed directly to `gzip.GzipFile`. Only
`readline()` is used:

```python
with gzip.GzipFile(fileobj=body, mode="rb") as manifest:
    first_line = manifest.readline()
```

The implementation does not:

- call `Body.read()` without a size;
- decompress the complete manifest into a bytes object;
- create a local `wet.paths.gz`;
- create an extracted manifest text file.

### Final WET archive

The referenced object is streamed through Boto3's `download_fileobj()` into:

```text
downloads/<WET filename>.part
```

After a complete download, the temporary file atomically replaces:

```text
downloads/<WET filename>
```

Handled Boto3 or filesystem failures remove the `.part` file.

### Printing WET content

The local gzip archive is opened in text mode and iterated:

```python
with gzip.open(path, mode="rt", encoding="utf-8", errors="replace") as wet:
    for line in wet:
        output.write(line)
```

No list of lines and no complete decompressed string is created. Invalid UTF-8
bytes are replaced so one damaged text sequence does not terminate a long
stream.

## Manifest entry handling

Common Crawl manifests normally contain plain object keys:

```text
crawl-data/CC-MAIN-2022-05/segments/.../wet/...warc.wet.gz
```

The parser also accepts a complete S3 URI:

```text
s3://commoncrawl/crawl-data/.../file.warc.wet.gz
```

It rejects:

- empty first lines;
- HTTP or other URI schemes;
- S3 references without a bucket or object key;
- keys that end in `/` instead of a filename;
- invalid UTF-8 manifest entries.

## Python API

Read only the first manifest entry:

```python
from commoncrawl_s3.main import create_s3_client, read_first_manifest_object


client = create_s3_client()
wet_object = read_first_manifest_object(client)
print(wet_object.uri)
```

Run the complete workflow:

```python
from pathlib import Path

from commoncrawl_s3.main import run


result = run(output_dir=Path("downloads"))
print(result.lines_printed)
```

Stream an already downloaded gzip archive:

```python
from pathlib import Path

from commoncrawl_s3.main import print_gzip_lines


count = print_gzip_lines(Path("downloads/example.warc.wet.gz"))
```

## Testing

Run the Common Crawl tests:

```bash
python -m pytest -v tests/test_main.py
```

Run the complete project:

```bash
python -m pytest -v
```

The tests use a fake S3 client and in-memory gzip fixtures. They do not contact
AWS or download a real WET archive.

Coverage includes:

- requested bucket, manifest key, and AWS region;
- normal signed Boto3 configuration;
- optional unsigned configuration;
- plain object keys and complete S3 URIs;
- invalid manifest references;
- first-line-only manifest processing;
- S3 response-body closure;
- invalid manifest gzip handling;
- atomic WET downloads;
- partial-file cleanup after S3 failures;
- incremental gzip line output;
- complete workflow orchestration;
- CLI error reporting.

## Troubleshooting

### `Unable to locate credentials`

Configure a valid AWS identity:

```bash
aws configure
```

Then verify Boto3 can resolve it:

```bash
aws sts get-caller-identity
```

### `AccessDenied` with `--unsigned`

Remove `--unsigned` and use normal AWS credentials. Common Crawl's current S3
API policy rejects anonymous requests in many environments even though the data
itself requires no special IAM permission.

### The command produces too much terminal output

Redirect stdout:

```bash
python -m commoncrawl_s3 > commoncrawl-wet.txt
```

### A `.part` file appears

The process may have been forcibly terminated. Handled download failures remove
partial files automatically. A subsequent successful run replaces the
temporary file.

### The WET archive uses substantial disk space

This is expected: the task requires the final referenced object to be stored
locally. Confirm sufficient free disk space before starting.
