# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `Hyperbee::batch` returns a `Batch`, like JS Hyperbee's `batch()`: `put`, `del` and `get` stage
  changes in memory, and `Batch::commit` appends them all in one atomic append. Dropping a batch
  discards it. Each change is still its own block, but a block keeps only the tree nodes no later
  change in the batch rewrote, as JS does, so 1000 puts in a batch take 15 KB against 100 KB one
  at a time. Nothing outside the batch sees its changes before the commit, since the batch reads
  the tree through a block cache of its own.
- `HyperbeeError::CoreChangedWhileStaging`: something else appended to the core while a change
  or a batch was being prepared.
- `Hyperbee::watch` and `Prefixed::watch` wait for keys in a range to change.
- `Hyperbee::diff` and `Prefixed::diff` stream the keys that changed since an earlier version,
  reading only the parts of the two trees that differ.
- `Hyperbee::checkout` reads a bee as it was at an earlier version. `Hyperbee::is_writable` is false
  for it, and changing it is `HyperbeeError::CheckoutIsReadOnly`.
- `HyperbeeError::is_block_not_stored` says that a block was missing and not waited for, as in a bee
  on `Hypercore::with_get_offline`, which reads only what is stored locally.
- `HyperbeeError::NoTreeNodeInBlock`, for a checkout of a version inside a batch, or a corrupt tree.
- `Hyperbee::get_header`, and `Header` is public. JS `bee.getHeader()`.

### Changed

- A traversal ends after its first error, as in JS. Before, it went on without what could not be read,
  or panicked.
- Building no longer needs `protoc`: the code generated from `schema.proto` is committed.
- Uses the `hypercore` that supports JS hypercore 11's manifests, so a bee can be read from a core
  whose key is its manifest's hash.

### Fixed

- A traversal waiting for a block no longer uses a whole CPU core.
- Traversing a sub also yielded keys outside it that start with the same bytes, such as those of the
  sub `ab` for the sub `a`, with the wrong part cut off, and panicked if a key was the sub's prefix.
- `put`s and `del`s at the same time queue, as in JS. Before, some failed, or could append a block
  whose pointers were off by one. A change still fails with
  `HyperbeeError::CoreChangedWhileStaging` if something other than this bee, its clones, subs and
  batches appends to the core meanwhile.
- A `put` or `del` no longer affects a traversal that is already running, which could skip or repeat
  keys, and one that fails no longer affects the tree: it could hide stored keys until the bee was
  reopened.

### Removed



## [0.6.0] - 2026-12-06

### Added

- CI checks for pull requests
- `Hyperbee::core` returns a reference to the underlying `Hypercore`. Replicate a bee through it:
  `bee.core().replicate(stream)`, polling the returned `Replicator` yourself.
- `Hyperbee` implements `Clone`. Clones are cheap and share the same tree and `Hypercore`, so a clone can be moved into a future that doesn't borrow the original.

### Changed

- `hypercore` bumped to `0.17.0-alpha.2`, which uses `hypercore_handshake` 0.7.
- `Hyperbee::version` is no longer `async`. Remove the `.await` from calls to them.
- Hyperbee no longer uses async locks internally. `Tree`, `Blocks`, block entries and the FFI wrappers have no lock, and tree nodes and the block cache use sync locks that are never held across an `.await`. A block fetch that waits on the network no longer blocks other operations on the same node.
- FFI: `Hyperbee.version()` and `Hyperbee.sub()` are no longer async. Remove the `await` from calls to them.
- `TraverseConfig::in_bounds` takes a slice instead of a `&Vec` now.
- Bumped upstream dependencies.
- No longer depends on `hypercore_handshake` directly; use hypercore's re-export,
  `hypercore::hypercore_handshake`.
- Fixed broken python tests. FFI requires tokio now.
- Work around some broken python & FFI tests
- Reading a block that is not stored locally now waits for replication to deliver it, as in JS, instead of failing with `NoBlockAtSeqError`. Uses hypercore 0.17.0-alpha.2's waiting `Hypercore::get`.
- `Hyperbee::from_hypercore` takes anything that converts into a `Hypercore`.
- Traversal streams are `Send`, so they can be moved across threads.

### Fixed

- Traversing an empty bee (one with no root yet) failed with `NoRootError`. It now yields an
  empty stream, as `get` on an empty bee returns `None`.

### Removed



## [0.5.0] - 2024-08-25

### Added

- Added `Hyperbee::from_hypercore`.
- Made `HyperbeeError` non-exhaustive [#32](https://github.com/cowlicks/hyperbee/pull/32)

### Changed

- Update to latest Hypercore with IO type erased. This resulted in 4 dependencies being removed.

### Removed

- Removed some types that should not have been public:
    * `HyperbeeBuilder` this was impossible to use anyway because it required a private type (`Tree`).
    * `HyperbeeBuilderError` consumers should use `HyperbeeError` instead.


## [0.4.0] - 2024-03-31

### Added

- Infastructure to publish python package. The package will be published when this is released.
- Added docstrings to ffi functions
- `ffi` feature now default so that we can build and distribute python packages. This will be fixed when package in split into workspaces.
- `ffi` feature added that lets us build libraries for other languages. Includes `Hyperbee`'s `.get`, `.put`, `.del`, and `.sub` methods. Only Python has been tested so far. Generating bindings is documented in the README.

### Changed

- `Debug` implementation for `Children`, `Child`, `Node` and `BlockEntry` changed to be more readable.
- On-disk binary output is now identical to JavaScript Hyperbee.
- `Hyperbee` no longer takes a generic parameter with `CoreMem` bound.

### Removed

- `Hyperbee::print` and `Hyperbee::height` are removed from the default API. They can still be accessed by enabling the `debug` feature.
- `CoreMem` trait and all usage of it.



## [0.3.1] - 2024-02-29

## [0.3.0] - 2024-02-29

### Added

- Make `prefixed` module, `HyperbeeBuilderError`, and `messages::header::Metadata` public

### Changed

- Make `Hyprebee::traverse` and `Prefixed::traverse` return `impl Stream<Item = KeyDataResult>`.
- Make `Prefixed::traverse` strip prefix and separator from yielded keys. The method now returns `impl Stream` instead of `Traverse`.
- Now the `.sub` method, and `Prefixed` struct require configuration with `PrefixedConfig`, which has a `seperator` field. This separates the key and the prefix.
`separor` defaults to the NULL byte, which is the same as the JavaScript implementation.

### Removed

- `BlockEntry`, `KeyValue`, `Node` and `Child` are now private
- You can now no longer manually construct `Traverse` or `Prefixed` structs

## [0.2.2] - 2024-02-23

### Added

- More docs
- Add Rust to JavaScript integration tests for file system data

### Changed

- Move `tracing-subscriber`from regular dependencies to dev-dependencies

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperbee/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/cowlicks/hyperbee/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/cowlicks/hyperbee/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/cowlicks/hyperbee/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/cowlicks/hyperbee/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/cowlicks/hyperbee/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/cowlicks/hyperbee/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/cowlicks/hyperbee/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/cowlicks/hyperbee/releases/tag/v0.2.0
