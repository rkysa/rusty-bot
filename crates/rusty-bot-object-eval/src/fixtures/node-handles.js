const fs = objectFs;
const r = await fs.open(input, 'r');
const buffer = Buffer.alloc(5, 9);
const first = await r.read(buffer, 2, 2, null);
const bytes = new Uint8Array(6).fill(9);
const view = new DataView(bytes.buffer, 1, 4);
const second = await r.read({buffer:view, offset:1, length:2, position:-1});
const third = await r.read(buffer, {offset:0, length:1});
const rest = await r.read();
const eof = await r.read(buffer, 0, 1);
const closed = (await r.close()) === undefined && (await r.close()) === undefined;
const err = async fn => { try { await fn(); } catch (e) { return [e.name,e.code]; } };
const afterClose = await err(() => r.read(buffer));
const w = await fs.open('scratch/out', 'wx');
const typedWrite = await w.write(view, {offset:1, length:2, position:null});
const textWrite = await w.write('🌲', null, 'utf8');
const encoded = await w.write('00ff', undefined, 'hex');
const closeWrite = (await w.close()) === undefined;
return {
  classes:[r.constructor.name, w.constructor.name],
  sizes:[first.bytesRead, second.bytesRead, third.bytesRead, rest.bytesRead, eof.bytesRead,
         typedWrite.bytesWritten, textWrite.bytesWritten, encoded.bytesWritten],
  views:[first.buffer === buffer, second.buffer === view, third.buffer === buffer, typedWrite.buffer === view],
  resultTypes: [first, second, rest, typedWrite, textWrite].map(x => Object.getPrototypeOf(x) === null),
  defaultBuffer: [Buffer.isBuffer(rest.buffer), rest.buffer.length, rest.buffer.subarray(0, rest.bytesRead).toString('hex')],
  strings:[textWrite.buffer, encoded.buffer],
  bytes:[Array.from(bytes), Array.from(buffer)],
  closed, closeWrite, afterClose,
  exclusive:await err(() => fs.open('scratch/out', 'wx')),
  final:await fs.readFile('scratch/out', 'hex'),
};
