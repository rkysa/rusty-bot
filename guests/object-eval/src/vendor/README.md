# Buffer sources

These files are the original `index.js` sources from the pinned npm releases:

- [`buffer` 6.0.3](https://www.npmjs.com/package/buffer/v/6.0.3) (MIT)
- [`base64-js` 1.5.1](https://www.npmjs.com/package/base64-js/v/1.5.1) (MIT)
- [`ieee754` 1.2.1](https://www.npmjs.com/package/ieee754/v/1.2.1) (BSD-3-Clause)

The adjacent `.LICENSE` files contain the upstream notices. The guest build
uses a private wrapper with only these two dependencies. `build.rs` replaces
Buffer's eager hex table with QuickJS's native hex encoder before compiling
the wrapper. `buffer_compat.js` adapts the common encoding and Buffer type
checks to the guest. No package or module loader is available to scripts.
