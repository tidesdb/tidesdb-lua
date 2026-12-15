# tidesdb-lua

tidesdb-lua is the official Lua binding for TidesDB.

TidesDB is a fast and efficient key-value storage engine library written in C. The underlying data structure is based on a log-structured merge-tree (LSM-tree). This Lua binding uses the LuaJIT FFI to provide an idiomatic Lua interface to TidesDB with full support for all features.

This release targets TidesDB 10.3.0. Coming from tidesdb-lua 0.7.x on TidesDB 9, read [Migrating from 0.7.x](doc/lua.md#migrating-from-07x) first.

For the Lua reference see [doc/lua.md](doc/lua.md) or the [TidesDB Lua Reference](https://tidesdb.com/docs/v10/bindings/lua/reference/).

## License

Multiple licenses apply:

- Mozilla Public License Version 2.0 (TidesDB)
- BSD 3-Clause (Snappy)
- BSD 2-Clause (LZ4)
- BSD 2-Clause (xxHash - Yann Collet)
- BSD (Zstandard)

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.
