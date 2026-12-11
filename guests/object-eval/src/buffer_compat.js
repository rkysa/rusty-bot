// Adapt the pinned browser Buffer without changing the vendored sources.
// No Node modules or IO capabilities involved; all data lives in the guest.
function configureBuffer(Buffer, encodeText, decodeText) {
  const U8 = Uint8Array;
  const from = Buffer.from;
  const byteLength = Buffer.byteLength;
  const toString = Function.call.bind(Buffer.prototype.toString);
  const toBase64 = Function.call.bind(U8.prototype.toBase64);
  const subarray = Function.call.bind(U8.prototype.subarray);
  const wellFormed = Function.call.bind(String.prototype.toWellFormed);
  const isPrototypeOf = Function.call.bind(Object.prototype.isPrototypeOf);
  const view = bytes => from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const clamp = (n, length) => Math.min(Math.max(Math.trunc(+n) || 0, 0), length);

  function unknownEncoding(encoding) {
    const error = new TypeError('Unknown encoding: ' + encoding);
    error.code = 'ERR_UNKNOWN_ENCODING';
    throw error;
  }

  Buffer.isBuffer = value => isPrototypeOf(Buffer.prototype, value);
  Buffer.isEncoding = encoding => nodeEncoding(encoding) !== undefined;
  Buffer.from = function (value, encodingOrOffset, length) {
    if (typeof value !== 'string') return from(value, encodingOrOffset, length);
    const name = typeof encodingOrOffset === 'string' && encodingOrOffset || 'utf8';
    switch (nodeEncoding(name)) {
      case 'utf8': return view(encodeText(wellFormed(value)));
      case 'base64url': return from(value, 'base64');
      case 'hex': {
        // Node stops before the first invalid pair (including half-valid pairs).
        const prefix = /^(?:[\da-fA-F]{2})*/.exec(value)[0];
        return view(U8.fromHex(prefix));
      }
      case undefined: return unknownEncoding(name);
      default: return from(value, name);
    }
  };
  Buffer.byteLength = function (value, encoding) {
    const name = nodeEncoding(encoding);
    if (typeof value === 'string') {
      if (name === undefined || name === 'utf8') return encodeText(wellFormed(value)).byteLength;
      if (name === 'base64' || name === 'base64url') {
        // Like Node, this predicts from the encoded length, assuming valid data.
        const length = value.length - (value.endsWith('==') ? 2 : value.endsWith('=') ? 1 : 0);
        return Math.floor(length * 3 / 4);
      }
    }
    return byteLength(value, encoding);
  };
  Buffer.prototype.toString = function (encoding, start, end) {
    const length = this.byteLength;
    const first = clamp(start, length);
    const last = end === undefined ? length : clamp(end, length);
    if (last <= first) return '';
    const name = encoding || 'utf8';
    switch (nodeEncoding(name)) {
      // The upstream UTF-8 decoder replaces individual invalid bytes; use the
      // guest's decoder so a malformed subsequence matches Node's replacement.
      case 'utf8': return decodeText(subarray(this, first, last));
      case 'base64url': return toBase64(subarray(this, first, last), {alphabet:'base64url', omitPadding:true});
      case undefined: return unknownEncoding(name);
      default: return toString(this, name, first, last);
    }
  };
  Buffer.prototype.toLocaleString = Buffer.prototype.toString;
  return Buffer;
}
