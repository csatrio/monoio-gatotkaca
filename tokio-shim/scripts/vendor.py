#!/usr/bin/env python3
"""Maintains vendor-tokio.toml and checks the vendored tokio files against upstream.

    python3 -I scripts/vendor.py manifest   # rewrite vendor-tokio.toml (keeps the [patch-notes] section)
    python3 -I scripts/vendor.py check      # fail if a "patched" file has no `gk:` marker, the manifest is
                                            # stale, ../tokio-shim-macros differs from tokio-macros 2.7.2
                                            # (except MACROS_PATCHED files, which carry `gk:` markers),
                                            # or a src/tokio_test line differs from tokio-test 0.4.6 without
                                            # a `gk:` marker on that line

Upstream is the tokio git tag below, read with `git show` from a local clone (default
/home/csatrio/rust-dev/tokio, override with TOKIO_REPO); the registry copy of tokio-1.54.1 is the fallback.
Files that exist upstream under the same relative path are vendored; everything in OWN is shim code.
"""
import os, subprocess, sys, pathlib

TAG = "tokio-1.54.1"
COMMIT = "b53b2001ed2ccfd9b87e32a0c6da1a1eebdc80b8"
HERE = pathlib.Path(__file__).resolve().parent.parent  # tokio-shim/
REPO = os.environ.get("TOKIO_REPO", "/home/csatrio/rust-dev/tokio")
# Shim-written files (not copies of an upstream file of the same path).
OWN = {
    "src/lib.rs", "src/fs.rs", "src/signal/pump.rs", "src/process.rs", "src/gk.rs",
    "src/time/mod.rs", "src/task/mod.rs", "src/task/coop.rs", "src/runtime/mod.rs",
    "src/runtime/context.rs", "src/runtime/local_runtime.rs", "src/task/local_set.rs", "src/io/async_fd.rs", "src/io/poll_evented.rs",
    # net: the shim's mio replacement (SH-NET)
    "src/net/sys/mod.rs", "src/net/sys/tcp.rs", "src/net/sys/udp.rs", "src/net/sys/uds.rs",
    "src/net/sys/pipe.rs", "src/net/sys/resolve.rs",
}
# Files derived from another upstream crate (tokio-test 0.4.6, MIT).
TOKIO_TEST = "src/tokio_test/"
# Other upstream crates (tag in the tokio clone, directory in the clone, crates.io name-version).
MACROS = ("tokio-macros-2.7.2", "tokio-macros", "tokio-macros-2.7.2")
TEST = ("tokio-test-0.4.6", "tokio-test", "tokio-test-0.4.6")
MACROS_DIR = HERE.parent / "tokio-shim-macros"
# tokio_test files that are not copies of a tokio-test file.
TOKIO_TEST_OWN = {"src/tokio_test/mod.rs"}


def upstream(path):
    rel = "tokio/" + path
    r = subprocess.run(["git", "-C", REPO, "show", f"{TAG}:{rel}"], capture_output=True)
    if r.returncode == 0:
        return r.stdout
    import glob
    for d in glob.glob(os.path.expanduser("~/.cargo/registry/src/*/tokio-1.54.1")):
        p = pathlib.Path(d) / path
        if p.exists():
            return p.read_bytes()
    return None


def upstream_crate(crate, path):
    """`path` (relative to the crate root) of another upstream crate: git tag first, registry fallback."""
    tag, sub, reg = crate
    r = subprocess.run(["git", "-C", REPO, "show", f"{tag}:{sub}/{path}"], capture_output=True)
    if r.returncode == 0:
        return r.stdout
    import glob
    for d in glob.glob(os.path.expanduser(f"~/.cargo/registry/src/*/{reg}")):
        p = pathlib.Path(d) / path
        if p.exists():
            return p.read_bytes()
    return None


# tokio-shim-macros files patched on purpose: they differ from tokio-macros and carry `gk:` markers.
MACROS_PATCHED = {"src/entry.rs"}


def check_macros():
    """tokio-shim-macros/src and its LICENSE copy must equal tokio-macros 2.7.2, except the files in
    MACROS_PATCHED, which must differ and carry a `gk:` marker."""
    bad = 0
    pairs = [(p, "src/" + str(p.relative_to(MACROS_DIR / "src"))) for p in sorted((MACROS_DIR / "src").rglob("*.rs"))]
    pairs.append((MACROS_DIR / "LICENSE-MIT-TOKIO", "LICENSE"))
    for local, up in pairs:
        want = upstream_crate(MACROS, up)
        if want is None:
            print(f"FAIL  tokio-shim-macros/{local.relative_to(MACROS_DIR)}: no upstream {MACROS[0]}/{up}")
            bad = 1
        elif up in MACROS_PATCHED:
            if want == local.read_bytes() or b"gk:" not in local.read_bytes():
                print(f"FAIL  tokio-shim-macros/{local.relative_to(MACROS_DIR)}: listed as patched but equal to upstream or without a `gk:` marker")
                bad = 1
        elif want != local.read_bytes():
            print(f"FAIL  tokio-shim-macros/{local.relative_to(MACROS_DIR)} differs from {MACROS[0]}/{up}")
            bad = 1
    return bad


def check_tokio_test():
    """src/tokio_test files equal tokio-test 0.4.6 except lines that carry a `gk:` marker."""
    import difflib
    bad = 0
    for p in sorted((HERE / TOKIO_TEST).iterdir()):
        f = str(p.relative_to(HERE))
        if f in TOKIO_TEST_OWN:
            continue
        up = "LICENSE" if p.name.startswith("LICENSE") else "src/" + p.name
        want = upstream_crate(TEST, up)
        if want is None:
            print(f"FAIL  {f}: no upstream {TEST[0]}/{up}")
            bad = 1
            continue
        a, b = want.decode().splitlines(), p.read_text().splitlines()
        for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
            if tag == "equal":
                continue
            unmarked = [l for l in b[j1:j2] if "gk:" not in l]
            if tag == "delete" or unmarked:
                print(f"FAIL  {f}:{j1 + 1}: differs from {TEST[0]}/{up} without a `gk:` marker")
                bad = 1
    return bad


def files():
    out = []
    for p in sorted((HERE / "src").rglob("*.rs")):
        out.append(str(p.relative_to(HERE)))
    return out


def classify():
    rows = []
    for f in files():
        if f in OWN:
            rows.append((f, None, "own"))
        elif f.startswith(TOKIO_TEST):
            rows.append((f, None, "tokio-test"))
        else:
            up = upstream(f)
            if up is None:
                rows.append((f, None, "own"))
            elif up == (HERE / f).read_bytes():
                rows.append((f, "tokio/" + f, "verbatim"))
            else:
                rows.append((f, "tokio/" + f, "patched"))
    return rows


def manifest():
    rows = classify()
    notes = ""
    mp = HERE / "vendor-tokio.toml"
    if mp.exists():
        s = mp.read_text()
        i = s.rfind("# --- patch notes (hand-written")
        if i >= 0:
            notes = s[i:]
    lines = [
        "# Generated by scripts/vendor.py (files); the hand-written part starts at the \"patch notes\" line at the end.",
        "# Vendored code is tokio, MIT, Copyright (c) Tokio Contributors (see LICENSE-MIT-TOKIO).",
        "[upstream]",
        'repo = "https://github.com/tokio-rs/tokio"',
        f'tag = "{TAG}"',
        f'commit = "{COMMIT}"',
        'macros_crate = "tokio-macros 2.7.2 (registry), vendored whole in ../tokio-shim-macros"',
        'test_crate = "tokio-test 0.4.6: macros.rs and task.rs only (src/tokio_test/)"',
        "",
    ]
    for f, up, st in rows:
        if st == "own":
            continue
        lines.append("[[file]]")
        lines.append(f'path = "{f}"')
        lines.append(f'upstream = "{up}"' if up else 'upstream = "tokio-test-0.4.6/src/' + f[len(TOKIO_TEST):] + '"')
        lines.append(f'status = "{st}"')
        lines.append("")
    own = [f for f, _, st in rows if st == "own"]
    lines.append("# Shim-written files (derived from upstream where the name says so, but not copies):")
    lines.append("own = [" + ", ".join(f'"{f}"' for f in own) + "]")
    lines.append("")
    text = "\n".join(lines) + "\n" + notes
    mp.write_text(text)
    n = {k: sum(1 for r in rows if r[2] == k) for k in ("verbatim", "patched", "tokio-test", "own")}
    print("vendor-tokio.toml written:", n)


def check():
    bad = 0
    for f, up, st in classify():
        if st == "patched":
            if b"gk:" not in (HERE / f).read_bytes():
                print(f"FAIL  patched without a `gk:` marker: {f}")
                bad = 1
    bad |= check_macros()
    bad |= check_tokio_test()
    # verbatim files compare equal by construction in classify(); also confirm the manifest is current
    mp = HERE / "vendor-tokio.toml"
    old = mp.read_text() if mp.exists() else ""
    manifest()
    if mp.read_text() != old:
        print("FAIL  vendor-tokio.toml was stale (rewritten): commit it")
        bad = 1
    sys.exit(bad)


if __name__ == "__main__":
    {"manifest": manifest, "check": check}.get(sys.argv[1] if len(sys.argv) > 1 else "", lambda: print(__doc__))()
