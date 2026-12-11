import { clean } from './nested/clean.mjs';

export async function readLabel(files) {
  let label = '';
  for await (const chunk of files.readResource('assets/label.txt')) label += decodeUtf8(chunk);
  return clean(label);
}
