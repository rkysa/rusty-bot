# Executed inside the sandbox, never on the provider host.
import base64, codecs, hashlib, json, os, stat, sys, tempfile, subprocess, selectors, signal, time


def stage_stream(source, target, size, sha256):
    # The toolbox acknowledgement is not proof of exact bytes. Verify the
    # staged length, stream into a peer temporary file, and checksum the same
    # bytes that will be atomically installed after persisting the claim.
    if not isinstance(size, int) or not 0 <= size <= 20 * 1024 * 1024:
        raise ValueError('invalid stream size')
    digest = hashlib.sha256()
    fd, temp = tempfile.mkstemp(prefix='.skill-write-', dir=os.path.dirname(target))
    try:
        with os.fdopen(fd, 'wb') as output:
            if source is not None:
                raw = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(raw, 'rb') as stream:
                    meta = os.fstat(stream.fileno())
                    if not stat.S_ISREG(meta.st_mode) or meta.st_size != size:
                        raise ValueError('invalid staged stream')
                    remaining = size
                    while remaining:
                        chunk = stream.read(min(65536, remaining))
                        if not chunk:
                            raise ValueError('short staged stream')
                        output.write(chunk)
                        digest.update(chunk)
                        remaining -= len(chunk)
                    if stream.read(1):
                        raise ValueError('long staged stream')
            elif size != 0:
                raise ValueError('missing staged stream')
            if digest.hexdigest() != sha256:
                raise ValueError('staged stream differs from upload')
            output.flush()
            os.fsync(output.fileno())
        return temp
    except BaseException:
        os.unlink(temp)
        raise
    finally:
        if source is not None:
            try: os.unlink(source)
            except OSError: pass

def trim_prefix(buf, count, context):
    # Retain enough preceding bytes to prove whether the new boundary cuts a
    # valid UTF-8 character; standalone continuation bytes are real output.
    context.extend(buf[:count])
    del context[:-3]
    del buf[:count]


def clipped_utf8_prefix(context, buf):
    for start in range(len(context)):
        lead = context[start]
        width = (2 if 0xc2 <= lead <= 0xdf else
                 3 if 0xe0 <= lead <= 0xef else
                 4 if 0xf0 <= lead <= 0xf4 else 0)
        missing = width - (len(context) - start)
        if width and 0 < missing <= len(buf):
            try:
                bytes(context[start:] + buf[:missing]).decode('utf-8')
                return missing
            except UnicodeDecodeError:
                pass
    return 0


args = json.loads(base64.b64decode(sys.argv[1]))
if set(args) == {'payload'}:
    payload = args['payload']
    try:
        with open(payload, 'rb') as f:
            raw = f.read(64 * 1024 * 1024 + 1)
        if len(raw) > 64 * 1024 * 1024:
            sys.exit(73)
        args = json.loads(raw)
    finally:
        try: os.unlink(payload)
        except OSError: pass
    if 'data_file' in args and args['data_file'] != payload + '.bin':
        sys.exit(73)
    if args.get('op') == 'write' and 'data_file' in args:
        data_file = args.pop('data_file')
        if 'data' in args:
            sys.exit(73)
        try:
            with open(data_file, 'rb') as f:
                data = f.read(20 * 1024 * 1024 + 1)
            if len(data) > 20 * 1024 * 1024:
                sys.exit(73)
            # Keep the original canonical fingerprint for existing claims.
            args['data'] = base64.b64encode(data).decode('ascii')
        finally:
            try: os.unlink(data_file)
            except OSError: pass
root = args.pop('ledger')
stream_temp = None
if args.get('op') == 'write_stream':
    import atexit
    stream_temp = stage_stream(args.pop('data_file', None), args['path'], args['size'], args['sha256'])
    def remove_temp():
        try: os.unlink(stream_temp)
        except FileNotFoundError: pass
    atexit.register(remove_temp)
key = args.pop('key')
name = hashlib.sha256(key.encode('utf-8')).hexdigest()
record = json.dumps(args, sort_keys=True, separators=(',', ':')).encode()
fingerprint = hashlib.sha256(record).hexdigest()
os.makedirs(root, mode=0o700, exist_ok=True)
claim = os.path.join(root, name + '.claim')
result = os.path.join(root, name + '.json')
try:
    fd = os.open(claim, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
except FileExistsError:
    # An incomplete claim is deliberately never retried, including when the
    # first worker died after the effect and before recording the result.
    try:
        with open(claim) as f:
            previous = f.read()
        if previous != fingerprint:
            sys.exit(71)
        with open(result) as f:
            cached = json.load(f)
        if cached['fingerprint'] != fingerprint:
            sys.exit(71)
        sys.exit(0)
    except (OSError, ValueError, KeyError):
        sys.exit(72)
with os.fdopen(fd, 'w') as f:
    f.write(fingerprint)
    f.flush()
    os.fsync(f.fileno())
# Persist the claim's directory entry before making any target side effect.
dirfd = os.open(root, os.O_RDONLY)
os.fsync(dirfd)
os.close(dirfd)
if args['op'] == 'write':
    data = base64.b64decode(args['data'], validate=True)
    # A failure after open may have truncated/partially written the file; leave
    # the claim pending and return uncertain rather than cache a false failure.
    with open(args['path'], 'wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    output = {'kind': 'write'}
elif args['op'] == 'write_stream':
    os.replace(stream_temp, args['path'])
    dirfd = os.open(os.path.dirname(args['path']), os.O_RDONLY | os.O_DIRECTORY)
    try: os.fsync(dirfd)
    finally: os.close(dirfd)
    output = {'kind': 'write_stream', 'size': args['size'], 'sha256': args['sha256']}
elif args['op'] == 'exec':
    started = time.monotonic()
    env = dict(os.environ) if args['inherit_env'] else {}
    env.update(args['env'])
    command = args['command']
    p = subprocess.Popen(command, shell=args['shell'], cwd=args['cwd'], env=env,
                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, start_new_session=True)
    selector = selectors.DefaultSelector()
    selector.register(p.stdout, selectors.EVENT_READ, 'stdout')
    selector.register(p.stderr, selectors.EVENT_READ, 'stderr')
    tail = bytearray()
    tail_context = bytearray()
    total = 0
    decoded_bytes = 0
    last_line_bytes = 0
    total_newlines = 0
    last_byte = None
    stats_tail = bytearray()
    stats_context = bytearray()
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    truncated = False
    timed_out = False
    drain_deadline = None
    spill = None
    spill_path = None
    # All bytes are written to spill from the beginning, so truncation does not
    # produce a misleading partial spill. Delete it when no truncation occurred.
    os.makedirs(args['spill_dir'], mode=0o700, exist_ok=True)
    fd, spill_path = tempfile.mkstemp(prefix='daytona-output-', dir=args['spill_dir'])
    spill = os.fdopen(fd, 'wb')
    while selector.get_map() or p.poll() is None:
        if args['timeout_ms'] is not None and not timed_out and (time.monotonic()-started)*1000 >= args['timeout_ms']:
            timed_out = True
            drain_deadline = time.monotonic() + 1.0
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        if drain_deadline is not None and time.monotonic() >= drain_deadline:
            # Descendants may have escaped the process group while retaining pipes.
            # Do not commit a complete result or claim termination.
            spill.close()
            sys.exit(74)
        for event, _ in selector.select(0.05):
            chunk = os.read(event.fd, 65536)
            if not chunk:
                selector.unregister(event.fileobj)
                continue
            channel = event.data
            sys.stdout.buffer.write(json.dumps({'channel': channel, 'data': base64.b64encode(chunk).decode()}, separators=(',', ':')).encode() + b'\n')
            sys.stdout.buffer.flush()
            spill.write(chunk)
            total += len(chunk)
            text = decoder.decode(chunk)
            decoded_bytes += len(text.encode('utf-8'))
            if '\n' in text:
                last_line_bytes = len(text.rsplit('\n', 1)[1].encode('utf-8'))
            else:
                last_line_bytes += len(text.encode('utf-8'))
            total_newlines += chunk.count(b'\n')
            last_byte = chunk[-1]
            stats_tail.extend(chunk)
            # Match the local capture's extra boundary byte and LF line counting.
            excess = len(stats_tail) - (args['max_bytes'] + 1)
            if excess > 0:
                trim_prefix(stats_tail, excess, stats_context)
            lines = stats_tail.count(b'\n') + (stats_tail[-1:] != b'\n')
            while lines > args['max_lines']:
                end = stats_tail.find(b'\n')
                if end < 0:
                    trim_prefix(stats_tail, len(stats_tail), stats_context)
                    break
                trim_prefix(stats_tail, end + 1, stats_context)
                lines -= 1
            if (total > args['max_bytes'] or decoded_bytes > args['max_bytes'] or
                    total_newlines + (last_byte != 10) > args['max_lines']):
                truncated = True
            tail.extend(chunk)
            if len(tail) > args['max_bytes']:
                trim_prefix(tail, len(tail) - args['max_bytes'], tail_context)
                truncated = True
            lines = tail.count(b'\n') + (bool(tail) and tail[-1] != 10)
            while lines > args['max_lines']:
                end = tail.find(b'\n')
                if end < 0:
                    trim_prefix(tail, len(tail), tail_context)
                    break
                trim_prefix(tail, end + 1, tail_context)
                lines -= 1
    code = p.wait()
    final_text = decoder.decode(b'', final=True)
    decoded_bytes += len(final_text.encode('utf-8'))
    if '\n' in final_text:
        last_line_bytes = len(final_text.rsplit('\n', 1)[1].encode('utf-8'))
    else:
        last_line_bytes += len(final_text.encode('utf-8'))
    if decoded_bytes > args['max_bytes']:
        truncated = True
    truncation = None
    if truncated:
        total_lines = total_newlines + (last_byte is not None and last_byte != 10)
        start = clipped_utf8_prefix(stats_context, stats_tail)
        text = bytes(stats_tail[start:]).decode('utf-8', 'replace')
        if text.endswith('\n'):
            text = text[:-1]
        tail_lines = text.count('\n') + 1 if text else 0
        partial = tail_lines == 1 and last_line_bytes > args['max_bytes']
        by = ('lines' if tail_lines >= args['max_lines'] or
              (total_lines == 1 and len(text.encode('utf-8')) <= args['max_bytes'])
              else 'bytes')
        if partial:
            encoded = text.encode('utf-8')
            start = max(0, len(encoded) - args['max_bytes'])
            while start < len(encoded) and encoded[start] & 0xc0 == 0x80:
                start += 1
            text = encoded[start:].decode('utf-8')
        elif by == 'bytes':
            text = text.split('\n', 1)[1] if '\n' in text else ''
        # Lossy decoding can expand invalid bytes even when the raw tail fits.
        # Prefer complete trailing lines; if the last line alone exceeds the
        # limit, retain its UTF-8-safe suffix and mark it partial.
        if len(text.encode('utf-8')) > args['max_bytes']:
            by = 'bytes'
            while '\n' in text and len(text.encode('utf-8')) > args['max_bytes']:
                text = text.split('\n', 1)[1]
            encoded = text.encode('utf-8')
            if len(encoded) > args['max_bytes']:
                start = len(encoded) - args['max_bytes']
                while start < len(encoded) and encoded[start] & 0xc0 == 0x80:
                    start += 1
                text = encoded[start:].decode('utf-8')
                partial = True
        truncation = {'content': text, 'truncated': True, 'truncatedBy': by,
                      'totalLines': total_lines, 'totalBytes': decoded_bytes,
                      'outputLines': text.count('\n') + 1 if text else 0,
                      'outputBytes': len(text.encode('utf-8')), 'lastLinePartial': partial,
                      'firstLineExceedsLimit': False, 'maxLines': args['max_lines'],
                      'maxBytes': args['max_bytes']}
    spill.flush()
    os.fsync(spill.fileno())
    spill.close()
    if not truncated:
        os.unlink(spill_path)
        spill_path = None
    if truncated:
        del tail[:clipped_utf8_prefix(tail_context, tail)]
    output = {'kind':'exec', 'exit_code': code if code >= 0 else None,
              'signal': -code if code < 0 else None, 'timed_out': timed_out,
              'stdout': base64.b64encode(tail).decode(),
              'stderr': '',
              'total_bytes': total, 'truncated': truncated, 'spill_path': spill_path,
              'truncation': truncation, 'last_line_bytes': last_line_bytes,
              'duration_ms': int((time.monotonic()-started)*1000)}
else:
    sys.exit(73)
fd, temp = tempfile.mkstemp(prefix='.result-', dir=root)
with os.fdopen(fd, 'w') as f:
    json.dump({'fingerprint': fingerprint, 'result': output}, f)
    f.flush()
    os.fsync(f.fileno())
os.replace(temp, result)
dirfd = os.open(root, os.O_RDONLY)
os.fsync(dirfd)
os.close(dirfd)
