const fs = objectFs;
const outcome = async fn => { try { return (await fn()) === undefined; } catch (e) { return e.code; } };
const first = await fs.mkdir('./scratch/work/nested/', {recursive:true});
const same = (await fs.mkdir('./scratch/work/nested/', {recursive:true})) === undefined;
const leaf = await fs.mkdir('./scratch/work/leaf/', {recursive:true});
const names = (await fs.readdir('scratch/work')).sort();
const dirents = (await fs.readdir('scratch/work', {withFileTypes:true, encoding:'buffer'}))
  .sort((a,b) => Buffer.compare(a.name,b.name))
  .map(e => [e.constructor.name, e.name.toString(), Buffer.isBuffer(e.name), e.parentPath,
             e.isDirectory(), e.isFile(), e.isBlockDevice(), e.isCharacterDevice(),
             e.isFIFO(), e.isSocket(), e.isSymbolicLink()]);
const dir = await fs.opendir('scratch/work', {encoding:'buffer'});
const iterated = [];
for await (const e of dir) iterated.push(e.name.toString());
const dirClosed = await outcome(() => dir.read());
const empty = await fs.opendir('scratch/work/leaf');
const emptyRead = await empty.read();
const emptyClose = (await empty.close()) === undefined;
const ordinary = await fs.mkdir('scratch/empty');
const dest = 'scratch/work/nested/copied';
const copied = await outcome(() => fs.copyFile(input, dest, 1));
const duplicate = await outcome(() => fs.copyFile(input, dest, 1));
const stats = await fs.stat(dest);
const big = await fs.stat(dest, {bigint:true});
const accessible = await outcome(() => fs.access(dest, 0));
const unlinkDir = await outcome(() => fs.rmdir('scratch/work/nested'));
const rmDir = await outcome(() => fs.rm('scratch/work'));
const renamed = await outcome(() => fs.rename(dest, 'scratch/moved'));
const unlinked = await outcome(() => fs.unlink('scratch/moved'));
const removed = await outcome(() => fs.rmdir('scratch/empty'));
const pruned = await outcome(() => fs.rm('scratch/work', {recursive:true}));
const forced = await outcome(() => fs.rm('scratch/absent', {force:true}));
const missing = await outcome(() => fs.access('scratch/work'));
return {
  first, same, leaf, names, dirents, iterated:iterated.sort(),
  dir:[dir.constructor.name, dir.path, dirClosed, emptyRead, emptyClose],
  types:[stats.constructor.name, stats.size, stats.isFile(), stats.isDirectory(), stats.isSocket(),
         big.constructor.name, typeof big.size, String(big.size), big.isFile()],
  operations:[ordinary === undefined, copied, duplicate, accessible, unlinkDir, rmDir, renamed,
              unlinked, removed, pruned, forced, missing],
};
