#!/bin/bash
# Builds the cross-version benchmark: the same request/response server source against the
# fork point (upstream monoio 0.2.4), an older fork commit and this tree, plus one client
# (from this tree) shared by every run. See run.sh.
#
#   bench/xversion/setup.sh            # base = 8675e94, old = 6d4d506, new = this tree
#   BASE=<rev> OLD=<rev> bench/xversion/setup.sh
#
# Output in target/xversion: worktrees base/ and old/, one crate per version (b-<v>/, binaries
# in b-<v>/t-plain/release: server, best (fork only); b-<v>/t-sync/release: wake) and client/.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
OUT=$ROOT/target/xversion
BASE=${BASE:-8675e94}
OLD=${OLD:-6d4d506}
mkdir -p "$OUT"
for v in base old; do
  rev=$BASE; [ $v = old ] && rev=$OLD
  if [ ! -d "$OUT/$v" ]; then git -C "$ROOT" worktree add -f --detach "$OUT/$v" "$rev"; fi
done
crate() { # <version> <monoio dir> <dependency line> <fork: 1|0>
  local d=$OUT/b-$1
  mkdir -p "$d"
  cat > "$d/Cargo.toml" <<TOML
[package]
name = "xbench"
version = "0.1.0"
edition = "2021"
[workspace]
[features]
sync = ["monoio/sync"]
[[bin]]
name = "server"
path = "$HERE/src/server.rs"
[[bin]]
name = "wake"
path = "$HERE/src/wake.rs"
required-features = ["sync"]
[dependencies]
$3
libc = "0.2"
TOML
  if [ "$4" = 1 ]; then
    printf '[[bin]]\nname = "best"\npath = "%s/src/best.rs"\n' "$HERE" >> "$d/Cargo.toml"
  fi
  (cd "$d" && CARGO_TARGET_DIR=$d/t-plain cargo build --release --bins \
     && CARGO_TARGET_DIR=$d/t-sync cargo build --release --features sync --bin wake)
}
crate base "$OUT/base/monoio" "monoio = { path = \"$OUT/base/monoio\", default-features = false, features = [\"async-cancel\", \"bytes\", \"iouring\", \"macros\", \"utils\"] }" 0
crate old "$OUT/old/monoio" "monoio = { package = \"adaptif-gatotkaca-monoio\", path = \"$OUT/old/monoio\" }" 1
crate new "$ROOT/monoio" "monoio = { package = \"adaptif-gatotkaca-monoio\", path = \"$ROOT/monoio\" }" 1
mkdir -p "$OUT/client"
cat > "$OUT/client/Cargo.toml" <<TOML
[package]
name = "xclient"
version = "0.1.0"
edition = "2021"
[workspace]
[[bin]]
name = "client"
path = "$HERE/client/main.rs"
[dependencies]
monoio = { package = "adaptif-gatotkaca-monoio", path = "$ROOT/monoio" }
[profile.release]
panic = "abort"
TOML
(cd "$OUT/client" && cargo build --release)
echo "built in $OUT"
