import { tally } from './helpers/count.mjs';

export async function run({ input, files }) {
  if ([typeof fetch, typeof process, typeof require, typeof objectFs, typeof os,
       typeof functions, typeof skills].some(value => value !== 'undefined')) {
    throw new Error('unexpected ambient capability');
  }
  const copy = await files.createOutput('copy');
  const report = await files.createOutput('report');
  let rows = 0;
  let bytes = 0;
  for await (const chunk of files.readInput('source')) {
    rows += tally(chunk);
    bytes += chunk.length;
    await copy.write(chunk);
  }
  const { readLabel } = await import('./helpers/label.mjs');
  const value = { rows, bytes, label: await readLabel(files) };
  if (input?.asset) {
    let bytes = 0;
    let checksum = 0;
    for await (const chunk of files.readResource(input.asset)) {
      bytes += chunk.length;
      checksum = (checksum + chunk[0]) >>> 0;
    }
    value.asset = { bytes, checksum };
  }
  await copy.close();
  await report.write(encodeUtf8(JSON.stringify(value)));
  await report.close();
  if (input?.fail === 'import') await import('node:fs');
  if (input?.fail === 'escape') await import('../../not-in-bundle.mjs');
  if (input?.fail === 'loop') for (;;) {}
  return value;
}
