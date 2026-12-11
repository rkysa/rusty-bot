// This factory and the bridge never enter global scope or the skill's module graph.
function skillFiles(transport) {
  const stringify = JSON.stringify;
  const parse = JSON.parse;
  const decode = Uint8Array.fromBase64.bind(Uint8Array);
  const encode = Function.prototype.call.bind(Uint8Array.prototype.toBase64);
  const subarray = Function.prototype.call.bind(Uint8Array.prototype.subarray);
  const byteLength = Function.prototype.call.bind(
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(Uint8Array.prototype), 'byteLength').get,
  );
  const request = (op, fields) => {
    const reply = parse(transport(stringify({ __proto__: null, op, ...fields })));
    if (!Object.hasOwn(reply, 'value')) throw new Error('skill file request failed');
    return reply.value;
  };
  const named = name => {
    if (typeof name !== 'string') throw new TypeError('expected a file name');
    return name;
  };
  return Object.freeze({
    async *readInput(name) {
      named(name);
      request('open_input', { name });
      for (;;) {
        const chunk = request('read_input', { name });
        if (chunk === null) return;
        yield decode(chunk);
      }
    },
    async *readResource(path) {
      const handle = request('open_resource', { path: named(path) });
      try {
        for (;;) {
          const chunk = request('read_resource', { handle });
          if (chunk === null) return;
          yield decode(chunk);
        }
      } finally {
        request('close_resource', { handle });
      }
    },
    async createOutput(name) {
      named(name);
      request('create_output', { name });
      return Object.freeze({
        async write(bytes) {
          if (!(bytes instanceof Uint8Array)) throw new TypeError('expected Uint8Array');
          const size = byteLength(bytes);
          for (let offset = 0; offset < size; offset += 16384) {
            request('write_output', { name, data: encode(subarray(bytes, offset, offset + 16384)) });
          }
        },
        async close() { request('close_output', { name }); },
      });
    },
  });
}
