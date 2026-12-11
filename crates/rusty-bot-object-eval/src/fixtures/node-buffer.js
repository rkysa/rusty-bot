const fs = objectFs;
const bare = await fs.readFile(input);
const nullable = await fs.readFile(input, {encoding: null});
const emptyEncoding = await fs.readFile(input, '');
const utf8 = await fs.readFile(input, 'UTF-8');
const hex = await fs.readFile(input, 'HEX');
const base64url = await fs.readFile(input, 'base64url');
const split = bare.subarray(1, 4);
const copy = Buffer.from(split);
split[0] = 65;
const sliced = bare.slice(0, 2);
sliced[0] = 7;
const value = Buffer.concat([sliced, Buffer.from('fbff', 'hex')]);
const inputBytes = new Uint8Array([9, 180, 255, 0, 9]);
const typed = new Uint16Array(inputBytes.buffer.slice(1, 5));
const path = 'scratch/binary';
const made = await fs.writeFile(path, value, {encoding: null});
const typedAppend = await fs.appendFile(path, typed);
const viewAppend = await fs.appendFile(path, new DataView(inputBytes.buffer, 1, 3));
const encoded = await fs.appendFile(path, '-_8', 'base64url');
let badEncoding;
try { await fs.readFile(input, 'invalid'); } catch (e) { badEncoding = [e.name, e.code]; }
return {
  value: await fs.readFile(path),
  bufferType: [Buffer.isBuffer(bare), bare instanceof Buffer, bare instanceof Uint8Array,
               Buffer.isBuffer(nullable), Buffer.isBuffer(emptyEncoding), Buffer.isBuffer(split),
               Buffer.isBuffer(sliced), Buffer.isBuffer(new Uint8Array(1))],
  copies: [copy.toString('hex'), nullable.toString('hex'), utf8, hex, base64url,
           nullable.toString(), value.readUInt16BE(2)],
  codec: [Buffer.from('-_8', 'base64url').toString('hex'), value.toString('base64url'),
          Buffer.isEncoding('BASE64URL'), Buffer.alloc(2).toString('hex')],
  writes: [made, typedAppend, viewAppend, encoded].every(result => result === undefined),
  badEncoding,
};
