// Count record separators without decoding arbitrary chunk boundaries.
export function tally(bytes) {
  let count = 0;
  for (const byte of bytes) if (byte === 10) count += 1;
  return count;
}
