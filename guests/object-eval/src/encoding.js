// Canonical encoding names shared by the guest's file facade and Buffer shim.
function nodeEncoding(value) {
  if (typeof value !== 'string') return;
  switch (value.toLowerCase()) {
    case 'utf8': case 'utf-8': return 'utf8';
    case 'utf16le': case 'utf-16le': case 'ucs2': case 'ucs-2': return 'utf16le';
    case 'latin1': case 'binary': return 'latin1';
    case 'ascii': return 'ascii';
    case 'hex': return 'hex';
    case 'base64': return 'base64';
    case 'base64url': return 'base64url';
  }
}
