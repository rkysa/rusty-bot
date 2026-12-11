# Sandboxed, read-only rg/fd orchestration. Input/output are JSON, not shell text.
import base64, bisect, errno, json, os, selectors, stat, subprocess, sys

RECORD_CAP = 65536
TEXT_PREFIX = 8192
FD_LINE_CAP = 1024 * 1024
KEY_CAP = 4096

class Failure(Exception):
    def __init__(self, code):
        self.code = code

def fail_os(e):
    code = {errno.ENOENT:'not_found', errno.EACCES:'permission_denied',
            errno.EPERM:'permission_denied', errno.ENOTDIR:'not_directory',
            errno.EISDIR:'is_directory', errno.EINVAL:'invalid'}.get(e.errno, 'unknown')
    raise Failure(code)

def decode_field(value):
    if 'text' in value:
        return value['text']
    raise Failure('invalid')

# rg JSON can contain a huge line and arbitrarily many submatches. Retain only
# a safe JSON-encoded prefix of lines, then discard the unused submatches.
class Record:
    def __init__(self):
        self.buf = bytearray()
        self.in_line = self.escape = self.clipped = self.discard = False
        self.prefix = 0
    def byte(self, b):
        if self.discard:
            return
        if self.in_line:
            if not self.escape and b == 34:
                if self.clipped:
                    while True:
                        try:
                            json.loads(b'"' + self.buf[self.prefix:] + b'"')
                            break
                        except (ValueError, UnicodeError):
                            if len(self.buf) == self.prefix:
                                raise Failure('invalid')
                            self.buf.pop()
                self.buf.append(b)
                self.in_line = False
                return
            if len(self.buf) - self.prefix < TEXT_PREFIX:
                self.buf.append(b)
            else:
                self.clipped = True
            if self.escape:
                self.escape = False
            elif b == 92:
                self.escape = True
            return
        self.buf.append(b)
        if self.buf.endswith(b'"lines":{"text":"') or self.buf.endswith(b'"lines":{"bytes":"'):
            self.in_line = True
            self.prefix = len(self.buf)
        if self.buf.endswith(b',"submatches":'):
            del self.buf[-len(b',"submatches":'):]
            self.buf.extend(b'}}')
            self.discard = True
        if len(self.buf) > RECORD_CAP:
            raise Failure('invalid')
    def event(self, directory):
        try:
            obj = json.loads(self.buf)
            ty = obj['type']
            if ty not in ('match', 'context'):
                return None
            data = obj['data']
            path = decode_field(data['path'])
            text = decode_field(data['lines'])
            n = data['line_number']
            if not path or not isinstance(n, int) or n < 1:
                raise Failure('invalid')
            if text.endswith('\n'):
                text = text[:-1]
                if text.endswith('\r'):
                    text = text[:-1]
            units = 0
            end = 0
            for c in text:
                width = 2 if ord(c) > 0xffff else 1
                if units + width > 500:
                    break
                units += width
                end += 1
            clipped = self.clipped or end < len(text)
            text = text[:end] + ('... [truncated]' if clipped else '')
            display = path.removeprefix('./') if directory else os.path.basename(path)
            matched = ty == 'match'
            sep = ':' if matched else '-'
            return (f'{display}{sep}{n}{sep} {text}', matched, clipped)
        except (KeyError, TypeError, ValueError, UnicodeError):
            raise Failure('invalid')

class Page:
    def __init__(self, q):
        self.q = q
        self.limit = min(q['limit'], 50000)
        self.cap = min(q['cap'], 50 * 1024)
        self.lines = []
        self.matched = 0
        self.used = 0
        self.more = self.truncated_bytes = self.truncated_lines = False
        self.next = None
    def push(self, row, matched, clipped, key, offset):
        try:
            raw = row.encode('utf-8')
            if offset < 0 or offset > len(raw):
                raise Failure('invalid')
            remain = raw[offset:].decode('utf-8')
        except UnicodeError:
            raise Failure('invalid')
        available = max(0, self.cap - self.used - bool(self.lines))
        if len(self.lines) >= self.limit or len(raw) - offset > available:
            self.more = True
            self.truncated_bytes = len(self.lines) < self.limit
            if not self.lines:
                end = min(available, len(raw) - offset)
                while end:
                    try:
                        piece = raw[offset:offset + end].decode('utf-8')
                        break
                    except UnicodeDecodeError:
                        end -= 1
                if not end:
                    raise Failure('invalid')
                self.lines.append(piece)
                self.matched += int(matched)
                self.truncated_lines |= clipped
                offset += end
            self.next = {'key':key, 'row_offset':offset}
            return True
        self.used += bool(self.lines) + len(raw) - offset
        self.lines.append(remain)
        self.matched += int(matched)
        self.truncated_lines |= clipped
        return False
    def result(self):
        return {'lines':self.lines, 'matched':self.matched, 'more':self.more,
                'truncated_bytes':self.truncated_bytes,
                'truncated_lines':self.truncated_lines, 'next':self.next}

def run(q):
    root = q['root']
    try:
        directory = stat.S_ISDIR(os.stat(root).st_mode)
    except OSError as e:
        fail_os(e)
    page = Page(q)
    start = q.get('position') or {'key': 0 if q['op'] == 'grep' else '', 'row_offset':0}
    if not isinstance(start, dict) or not isinstance(start.get('row_offset'), int) or start['row_offset'] < 0:
        raise Failure('invalid')
    if q['op'] == 'grep':
        if not isinstance(start.get('key'), int) or start['key'] < 0:
            raise Failure('invalid')
        cmd = ['rg', '--no-config', '--json', '--line-number', '--color=never', '--hidden', '--sort', 'path']
        if q['ignore_case']: cmd.append('--ignore-case')
        if q['literal']: cmd.append('--fixed-strings')
        if q.get('glob') is not None:
            glob = q['glob']
            neg = '!' if glob.startswith('!') else ''
            glob = glob[len(neg):]
            while glob.startswith('./'): glob = glob[2:]
            cmd += ['--glob', neg + glob]
        if q['context']:
            cmd += ['--context', str(min(q['context'], 9007199254740991))]
        cmd += ['--', q['pattern'], '.' if directory else root]
        cwd = root if directory else None
    elif q['op'] == 'find':
        if not isinstance(start.get('key'), str) or len(start['key'].encode('utf-8')) > KEY_CAP:
            raise Failure('invalid')
        pattern = q['pattern']
        while pattern.startswith('./'): pattern = pattern[2:]
        path_pattern = '/' in pattern
        relative_pattern = path_pattern and not os.path.isabs(pattern)
        cmd = ['fd', '--color=never', '--hidden']
        ancestor = root
        while True:
            if os.path.exists(os.path.join(ancestor, '.git')): break
            parent = os.path.dirname(ancestor.rstrip('/')) or '/'
            if parent == ancestor: break
            ancestor = parent
        else: pass
        if not os.path.exists(os.path.join(ancestor, '.git')):
            cmd.append('--no-require-git')
        cmd += ['--glob', '--threads', '1', '--print0']
        if path_pattern: cmd.append('--full-path')
        if relative_pattern:
            lower_pattern = pattern.lower() == pattern
            escaped = ''.join('\\' + c if c in '\\*?[]{}' else c for c in root.rstrip('/'))
            pattern = escaped + '/' + pattern
            if lower_pattern:
                cmd.append('--ignore-case')
        cmd += ['--', pattern, root]
        cwd = None
    else:
        raise Failure('invalid')
    try:
        proc = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except FileNotFoundError:
        raise Failure('not_supported')
    except OSError as e:
        fail_os(e)
    selector = selectors.DefaultSelector()
    selector.register(proc.stdout, selectors.EVENT_READ, 'out')
    selector.register(proc.stderr, selectors.EVENT_READ, 'err')
    record = Record()
    line = bytearray()
    err = bytearray()
    rows = []
    retained = 0
    index = 0
    stopped = False
    def accept_fd(raw):
        nonlocal retained
        try:
            text = raw.decode('utf-8')
        except UnicodeError:
            raise Failure('invalid')
        if not text: return
        if os.path.isabs(text):
            prefix = root.rstrip('/') + '/'
            if text.startswith(prefix): text = text[len(prefix):]
        elif text.startswith('./'):
            text = text[2:]
        if len(text.encode('utf-8')) > KEY_CAP or '\r' in text or '\n' in text:
            raise Failure('invalid')
        if text < start['key']: return
        i = bisect.bisect_left(rows, text)
        if i < len(rows) and rows[i] == text: return
        rows.insert(i, text)
        retained += max(0, len(text.encode('utf-8')) - (start['row_offset'] if text == start['key'] else 0)) + 1
        max_rows = min(page.limit, page.cap + 1) + 1
        while len(rows) > 2:
            last = rows[-1]
            size = max(0, len(last.encode('utf-8')) - (start['row_offset'] if last == start['key'] else 0)) + 1
            if len(rows) <= max_rows and retained - size <= page.cap + 1: break
            rows.pop()
            retained -= size
    try:
        while selector.get_map() and not stopped:
            for key, _ in selector.select():
                chunk = os.read(key.fileobj.fileno(), 8192)
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                if key.data == 'err':
                    err.extend(chunk[:max(0, 16384 - len(err))])
                elif q['op'] == 'find':
                    for b in chunk:
                        if b == 0:
                            accept_fd(line)
                            line.clear()
                        else:
                            if len(line) >= FD_LINE_CAP: raise Failure('invalid')
                            line.append(b)
                else:
                    for b in chunk:
                        if b == 10:
                            event = record.event(directory)
                            record = Record()
                            if event is not None:
                                if index >= start['key']:
                                    offset = start['row_offset'] if index == start['key'] else 0
                                    if page.push(*event, index, offset):
                                        stopped = True
                                        break
                                index += 1
                        else:
                            record.byte(b)
        if not stopped:
            if q['op'] == 'find' and line: accept_fd(line)
            if q['op'] == 'grep' and record.buf: raise Failure('invalid')
            status = proc.wait()
            if status not in ((0, 1) if q['op'] == 'grep' else (0,)):
                lower = bytes(err).lower()
                if b'regex parse error' in lower or b'error parsing glob' in lower or b'invalid glob' in lower:
                    raise Failure('invalid')
                raise Failure('unknown')
            if q['op'] == 'find':
                for row in rows:
                    if page.push(row, True, False, row, start['row_offset'] if row == start['key'] else 0): break
        return page.result()
    finally:
        selector.close()
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        proc.stdout.close()
        proc.stderr.close()

try:
    q = json.loads(base64.b64decode(sys.argv[1], validate=True))
    result = run(q)
    print(json.dumps(result, ensure_ascii=True))
except Failure as e:
    print(json.dumps({'error':e.code}))
except (ValueError, KeyError, TypeError, UnicodeError, OSError):
    print(json.dumps({'error':'invalid'}))
