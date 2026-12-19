# Working on merge-train

The Rust bot lives in `src`. Check the configurations under `examples` when changing configuration handling. Keep tests independent of live repositories.

Run these checks from the repository root.

```sh
nix develop -c cargo test
nix develop -c cargo clippy
```
