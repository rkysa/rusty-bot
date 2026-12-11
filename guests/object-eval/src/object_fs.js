// Injected into the trusted bindings closure, not installed as a global/module.
function createObjectFs(fsCall, fromBase64, toBase64, encodeText, decodeText, getBuffer) {
  const U8 = Uint8Array;
  const isView = ArrayBuffer.isView;
  const freeze = Object.freeze;
  const keys = Reflect.ownKeys;
  const isArray = Array.isArray;
  const isInteger = Number.isSafeInteger;
  const set = Function.call.bind(U8.prototype.set);
  const subarray = Function.call.bind(U8.prototype.subarray);
  const wellFormed = Function.call.bind(String.prototype.toWellFormed);
  const min = Math.min;
  const CHUNK = 8 * 1024;
  const MAX_READ = 64 * 1024 * 1024;
  const MAX_WRITE = 64 * 1024 * 1024;
  const DEFAULT_HANDLE_BUFFER = 16 * 1024;

  function fail(code, message, Type = Error) {
    const error = new Type(message);
    error.code = code;
    throw error;
  }
  function unsupported(message) { fail('ENOTSUP', message); }
  function pathString(path) {
    if (typeof path !== 'string') fail('ERR_INVALID_ARG_TYPE', 'objectFs requires a string path', TypeError);
    return path;
  }
  function optionsOf(options, allowed, {encodingString = false, nullable = false} = {}) {
    if (options === undefined || nullable && options === null) return {};
    if (encodingString && typeof options === 'string') return {encoding:options};
    if (options === null || typeof options !== 'object' || isArray(options)) {
      fail('ERR_INVALID_ARG_TYPE', 'objectFs requires an options object', TypeError);
    }
    const values = Object.create(null);
    for (const key of keys(options)) {
      if (!allowed.includes(key)) unsupported('unsupported objectFs option');
      values[key] = options[key];
    }
    return values;
  }
  const encodingOptions = {encodingString:true, nullable:true};
  function encodingOf(value, fallback, allowBuffer = false) {
    if (!value) return fallback;
    if (value === 'buffer') {
      if (allowBuffer) return 'buffer';
      fail('ERR_UNKNOWN_ENCODING', 'unknown encoding', TypeError);
    }
    const encoding = nodeEncoding(value);
    if (encoding === undefined) fail('ERR_INVALID_ARG_VALUE', 'invalid encoding', TypeError);
    return encoding;
  }
  function boolean(value) {
    if (value === undefined) return false;
    if (typeof value !== 'boolean') fail('ERR_INVALID_ARG_TYPE', 'option must be boolean', TypeError);
    return value;
  }
  function flagOf(flag, writableOnly = false) {
    if (!(['w','wx','a','ax'].includes(flag) || !writableOnly && flag === 'r')) unsupported('unsupported objectFs flag');
    return flag;
  }
  function bytesOf(view) {
    if (!isView(view)) fail('ERR_INVALID_ARG_TYPE', 'expected a Buffer, TypedArray or DataView', TypeError);
    return new U8(view.buffer, view.byteOffset, view.byteLength);
  }
  function bufferOf(bytes) {
    return getBuffer().from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }
  function decodeBytes(bytes, encoding) {
    if (encoding === 'utf8') return decodeText(bytes);
    const buffer = bufferOf(bytes);
    return encoding === 'buffer' ? buffer : buffer.toString(encoding);
  }
  function encodeString(text, encoding) {
    if (text.length > MAX_WRITE) fail('ENOSPC', 'scratch byte limit exceeded');
    const bytes = encoding === 'utf8' ? encodeText(wellFormed(text)) : getBuffer().from(text, encoding);
    if (bytes.byteLength > MAX_WRITE) fail('ENOSPC', 'scratch byte limit exceeded');
    return bytes;
  }
  function entryName(name, encoding) {
    return encoding === 'utf8' ? name : decodeBytes(encodeText(name), encoding);
  }

  class FileType {
    #directory;
    constructor(directory) { this.#directory = directory; }
    isDirectory() { return this.#directory; }
    isFile() { return !this.#directory; }
    isBlockDevice() { return false; }
    isCharacterDevice() { return false; }
    isFIFO() { return false; }
    isSocket() { return false; }
    isSymbolicLink() { return false; }
  }
  class Dirent extends FileType {
    constructor(entry, path, encoding) {
      super(entry.directory);
      this.name = entryName(entry.name, encoding);
      this.parentPath = path;
    }
  }
  class Stats extends FileType {
    constructor(size, directory) {
      super(directory);
      this.size = size;
    }
  }
  class BigIntStats extends Stats {}

  function sequential(position) {
    if (position != null && position !== -1 && position !== -1n) unsupported('only sequential file I/O is supported');
  }
  function ioRange(bytes, offsetOrOptions, length, position) {
    if (offsetOrOptions !== null && typeof offsetOrOptions === 'object') {
      ({offset:offsetOrOptions, length, position} = optionsOf(offsetOrOptions, ['offset','length','position']));
    }
    const offset = offsetOrOptions ?? 0;
    if (typeof offset !== 'number' || length != null && typeof length !== 'number') {
      fail('ERR_INVALID_ARG_TYPE', 'offset and length must be numbers', TypeError);
    }
    const count = length ?? bytes.byteLength - offset;
    if (!isInteger(offset) || !isInteger(count) || offset < 0 || count < 0 || offset + count > bytes.byteLength) {
      fail('ERR_OUT_OF_RANGE', 'invalid buffer range', RangeError);
    }
    sequential(position);
    return subarray(bytes, offset, offset + count);
  }
  function writeBytes(handle, buffer) {
    // A zero-byte write still checks the handle's mode and state.
    for (let offset = 0;;) {
      const chunk = subarray(buffer, offset, offset + CHUNK);
      fsCall('write', {handle, data:toBase64(chunk)});
      offset += chunk.length;
      if (offset >= buffer.length) break;
    }
  }

  class FileHandle {
    #handle;
    #closed = false;
    constructor(handle) { this.#handle = handle; }
    #checkOpen() {
      if (this.#closed) fail('EBADF', 'file handle is closed');
    }
    async read(buffer, offset, length, position) {
      this.#checkOpen();
      if (!isView(buffer)) {
        ({buffer, offset, length, position} = optionsOf(buffer, ['buffer','offset','length','position'], {nullable:true}));
        if (buffer === undefined) buffer = getBuffer().alloc(DEFAULT_HANDLE_BUFFER);
      }
      const bytes = ioRange(bytesOf(buffer), offset, length, position);
      let bytesRead = 0;
      do {
        const chunk = fromBase64(fsCall('read', {handle:this.#handle, length:min(bytes.length - bytesRead,CHUNK)}));
        if (chunk.length === 0) break;
        set(bytes, chunk, bytesRead);
        bytesRead += chunk.length;
      } while (bytesRead < bytes.length);
      return {__proto__:null, bytesRead, buffer};
    }
    async write(buffer, offset, length, position) {
      this.#checkOpen();
      let bytes;
      if (typeof buffer === 'string') {
        sequential(offset);  // write(string[, position[, encoding]])
        bytes = encodeString(buffer, encodingOf(length, 'utf8'));
      } else {
        bytes = ioRange(bytesOf(buffer), offset, length, position);
      }
      writeBytes(this.#handle, bytes);
      return {__proto__:null, bytesWritten:bytes.length, buffer};
    }
    async close() {
      if (this.#closed) return;
      this.#closed = true;
      fsCall('close', {handle:this.#handle});
    }
  }

  class Dir {
    #handle;
    #path;
    #encoding;
    #closed = false;
    constructor(handle, path, encoding) {
      this.#handle = handle;
      this.#path = path;
      this.#encoding = encoding;
    }
    get path() { return this.#path; }
    #checkOpen() {
      if (this.#closed) fail('ERR_DIR_CLOSED', 'directory handle is closed');
    }
    async close() {
      this.#checkOpen();
      this.#closed = true;
      fsCall('close_dir', {handle:this.#handle});
    }
    async read() {
      this.#checkOpen();
      const entry = fsCall('next_dir', {handle:this.#handle});
      return entry === null ? null : new Dirent(entry, this.path, this.#encoding);
    }
    async *[Symbol.asyncIterator]() {
      try {
        for (let entry; (entry = await this.read()) !== null;) yield entry;
      } finally { if (!this.#closed) await this.close(); }
    }
  }

  function readBytes(path) {
    const read = fsCall('read_file', {path});
    if (read.handle === undefined) return fromBase64(read.data);
    const handle = read.handle;
    try {
      if (!Number.isSafeInteger(read.size) || read.size < 0 || read.size > MAX_READ) {
        fail('EIO', 'invalid file size');
      }
      const all = new U8(read.size);
      let offset = 0;
      for (;;) {
        const bytes = fromBase64(fsCall('read', {handle, length:CHUNK}));
        if (bytes.length === 0) break;
        if (bytes.length > all.length - offset) fail('EIO', 'file exceeds declared size');
        set(all, bytes, offset);
        offset += bytes.length;
      }
      if (offset !== all.length) fail('EIO', 'file ended before declared size');
      return all;
    } finally { fsCall('close', {handle}); }
  }
  function writeFile(path, data, options, defaultFlag) {
    path = pathString(path);
    const {encoding, flag = defaultFlag} = optionsOf(options, ['encoding','flag'], encodingOptions);
    const text = typeof data === 'string';
    const name = encodingOf(encoding, 'utf8', !text);
    flagOf(flag, true);
    const bytes = text ? encodeString(data, name) : bytesOf(data);
    if (bytes.length > MAX_WRITE) fail('ENOSPC', 'scratch byte limit exceeded');
    if (bytes.length <= CHUNK) {
      fsCall('write_small', {path, flag, data:toBase64(bytes)});
      return;
    }
    const handle = fsCall('open', {path, flag});
    try {
      writeBytes(handle, bytes);
      fsCall('close', {handle});
    } catch (error) {
      try { fsCall('abort', {handle}); } catch (_) { /* preserve original failure */ }
      throw error;
    }
  }

  return freeze({
    async stat(path, options) {
      const {bigint, throwIfNoEntry} = optionsOf(options, ['bigint','throwIfNoEntry']);
      const big = boolean(bigint);
      try {
        const info = fsCall('stat', {path:pathString(path), bigint:big});
        return big ? new BigIntStats(BigInt(info.size), info.directory) : new Stats(info.size, info.directory);
      } catch (error) {
        if (error.code !== 'ENOENT' || throwIfNoEntry !== false) throw error;
      }
    },
    async access(path, mode) {
      if (mode != null && typeof mode !== 'number') fail('ERR_INVALID_ARG_TYPE', 'mode must be a number', TypeError);
      if (mode != null && mode !== 0) unsupported('only existence checks are supported');
      fsCall('stat', {path:pathString(path)});
    },
    async readdir(path, options) {
      path = pathString(path);
      const {encoding, withFileTypes} = optionsOf(options, ['encoding','withFileTypes'], encodingOptions);
      const name = encodingOf(encoding, 'utf8', true);
      const detailed = boolean(withFileTypes);
      const handle = fsCall('open_dir', {path});
      try {
        const entries = [];
        for (;;) {
          const entry = fsCall('next_dir', {handle});
          if (entry === null) break;
          entries.push(entry);
        }
        entries.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
        return entries.map(entry => detailed ? new Dirent(entry, path, name) : entryName(entry.name, name));
      } finally { fsCall('close_dir', {handle}); }
    },
    async opendir(path, options) {
      path = pathString(path);
      const {encoding} = optionsOf(options, ['encoding'], encodingOptions);
      const name = encodingOf(encoding, 'utf8', true);
      return freeze(new Dir(fsCall('open_dir', {path}), path, name));
    },
    async mkdir(path, options) {
      const {recursive} = optionsOf(options, ['recursive'], {nullable:true});
      return fsCall('mkdir', {path:pathString(path), recursive:boolean(recursive)}) ?? undefined;
    },
    async rmdir(path, options) {
      optionsOf(options, []);
      fsCall('remove', {path:pathString(path), directory_only:true, recursive:false, force:false});
    },
    async rm(path, options) {
      const {recursive, force} = optionsOf(options, ['recursive','force']);
      fsCall('remove', {path:pathString(path), directory_only:false, recursive:boolean(recursive), force:boolean(force)});
    },
    async unlink(path) { fsCall('unlink', {path:pathString(path)}); },
    async rename(oldPath, newPath) {
      fsCall('rename', {old:pathString(oldPath), new:pathString(newPath)});
    },
    async copyFile(source, dest, mode = 0) {
      if (mode !== 0 && mode !== 1) unsupported('only default copy or COPYFILE_EXCL (1) is supported');
      fsCall('copy', {source:pathString(source), dest:pathString(dest), exclusive:mode === 1});
    },
    async open(path, flags = 'r', mode) {
      if (mode != null) unsupported('file permissions are not supported');
      return freeze(new FileHandle(fsCall('open', {path:pathString(path), flag:flagOf(flags ?? 'r')})));
    },
    async readFile(path, options) {
      const {encoding, flag = 'r'} = optionsOf(options, ['encoding','flag'], encodingOptions);
      const name = encodingOf(encoding, 'buffer');
      if (flag !== 'r') unsupported('readFile requires read mode');
      return decodeBytes(readBytes(pathString(path)), name);
    },
    async writeFile(path, data, options) { writeFile(path, data, options, 'w'); },
    async appendFile(path, data, options) { writeFile(path, data, options, 'a'); },
  });
}
