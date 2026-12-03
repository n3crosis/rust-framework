#!/usr/bin/env bash
set -euo pipefail

# Use the CLI revisions that match this example's worker and wasm-bindgen crates.
cargo install --locked --git https://github.com/cloudflare/workers-rs \
    --rev a0ef31a9c92092800cb528f4cf73f40806b19ee1 worker-build --bin worker-build
cargo install --locked --git https://github.com/wasm-bindgen/wasm-bindgen \
    --rev c53e7bdca8b9884f0eb4ac06f3dd92bec4266e02 wasm-bindgen-cli --bin wasm-bindgen
