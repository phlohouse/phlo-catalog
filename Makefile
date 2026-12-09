.PHONY: check test clippy fmt build run

check: fmt clippy test

fmt:
	cargo fmt --all -- --check

clippy:
	cargo clippy --all-targets -- -D warnings

test:
	cargo test --all-targets

build:
	cargo build --release

run:
	cargo run -- serve
