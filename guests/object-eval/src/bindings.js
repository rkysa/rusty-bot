(async (host, args, modules, encodeText, decodeText) => {
  'use strict';
  const {source, input, allow_publish: allowPublish, functions: functionNames, skills: allowSkills} = args;
  const parse = JSON.parse;
  const stringify = JSON.stringify;
  const freeze = Object.freeze;
  const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
  const hasOwn = Object.hasOwn;
  const decode = Uint8Array.fromBase64.bind(Uint8Array);
  const encode = Function.call.bind(Uint8Array.prototype.toBase64);
  function fsCall(op, args) {
    const reply = parse(host(stringify({ ...args, op })));
    if (hasOwn(reply, 'error')) {
      const error = new Error(reply.error);
      if (hasOwn(reply, 'code')) error.code = reply.code;
      if (error.code === 'ERR_FS_EISDIR') error.name = 'SystemError';
      throw error;
    }
    return reply.value;
  }

  // Load the precompiled Buffer only when used. Pure transforms and UTF-8
  // reads don't spend fuel initializing it.
  let buffer;
  const getBuffer = () => buffer ??= modules.buffer()(encodeText, decodeText);
  Object.defineProperty(globalThis, 'Buffer', {get: getBuffer});
  let fs;
  const objectFs = {};
  for (const name of ['stat','access','readdir','opendir','mkdir','rmdir','rm','unlink',
                      'rename','copyFile','open','readFile','writeFile','appendFile']) {
    Object.defineProperty(objectFs, name, {
      enumerable: true,
      get: () => (fs ??= modules.fs()(fsCall, decode, encode, encodeText, decodeText, getBuffer))[name],
    });
  }
  freeze(objectFs);

  const parameters = ['input', 'objectFs'];
  const values = [input, objectFs];
  if (allowPublish) {
    parameters.push('publish');
    values.push((scratchPath, key, {ifVersion} = {}) => {
      fsCall('publish', {path:scratchPath, key, if_version:ifVersion});
    });
  }
  if (functionNames !== undefined) {
    const functions = Object.create(null);
    for (const name of functionNames) {
      functions[name] = async (...args) => fsCall('call_function', {name, args});
    }
    parameters.push('functions');
    values.push(freeze(functions));
  }
  if (allowSkills === true) {
    parameters.push('skills');
    values.push(freeze({run: async request => fsCall('run_skill', {request})}));
  }
  const script = new AsyncFunction(...parameters, '"use strict";\n' + source);
  const result = await script(...values);
  return stringify(result === undefined ? null : result);
})
