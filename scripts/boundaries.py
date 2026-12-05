#!/usr/bin/env python3
"""The rules behind check-boundaries.sh. Each rule appends (rule, path, line, detail)."""
import argparse, glob, json, os, re, subprocess, sys, tomllib

GLOB_FOLDERS = ["core", "backends", "languages", "service", "testing/crates", "examples"]
HARDWARE_WORDS = {"gpu", "wgpu", "shader", "texture", "npu", "frame", "image", "pixel", "camera", "mcu"}
UNSAFE_ALLOWED = (
    "core/abi",
    "core/capi",
    "core/loader",
    "core/runner",
    # A WebAssembly export needs `no_mangle`, one function in each.
    "examples/wasm_smoke",
    "examples/wasm_bindgen_host",
    # The RP2040 boot sector and the stack probe.
    "examples/chip_board",
    # The C worker SDK's API: the C boundary, every dd_* function of daedalus.h.
    "languages/cpp-sdk",
    # The worker side's packet stream: the one copy of stdout a worker takes, and its descriptor calls.
    "languages/worker-io",
    # perf_event_open, fork and exec: the board's counter tool, Linux only.
    "testing/crates/counters",
    # The client's C surface: the C ABI over the daemon client, with its own header.
    "languages/client-capi",
)
HEAP_FREE_TARGETS = ["thumbv7em-none-eabihf", "thumbv6m-none-eabi", "riscv32imac-unknown-none-elf"]
PRODUCT_NAMES = re.compile(r"\b(lemnos|eidos|ariadne|gaia|orion|helios)\b", re.I)
# The one exception to keeping Lemnos out (2026-11-14, the user's ruling, relayed by the stack's
# coordinator): process workers move large values in shared memory with exactly these three crates,
# from the Lemnos repository at exactly this revision, the copy the rest of the stack pins. They are
# product-neutral and depend only on libc. Any other crate from that repository, or these at another
# revision, is still refused, and the name stays out of every file but the lines that pin them.
SHM_CRATES = {"shm-fdpass", "shm-ring-buffers", "shm-ring-holds"}
SHM_URL = "https://github.com/Prometheus-Dynamics/Lemnos"
SHM_REV = "daa163ae4a8546c7e686d8f2eee62a2807c239b4"
HEAP_TOKENS = re.compile(r"\b(alloc::|std::|Vec<|Box<|extern\s+crate\s+alloc)|\bString::|(?<!:):\s*String\b|->\s*String\b|[<&(]\s*String\b")
FEATURE_GATE = re.compile(r'#\[cfg\((?:test|(?:any\()?feature\s*=\s*"(?:alloc|std|count-alloc|schema)")')

ITEM_KEYWORD = re.compile(r"\b(fn|impl|mod|struct|enum|trait|use|const|static|type)\b")
GATED_FILE = re.compile(r'#!\[cfg\(feature\s*=\s*"(?:alloc|std|count-alloc|schema)"\)\]')

violations = []


def report(rule, path, line, detail):
    violations.append((rule, path, line, detail))


def rel(root, path):
    return os.path.relpath(path, root)


# Where blank_comments_and_strings can have something to blank: a slash, a quote, or a raw
# string's opening (`r"`, `r#"`, `br"`).
TRIGGER = re.compile(r'[/"\']|b?r#*"')


def blank_comments_and_strings(text, keep_strings=False):
    """Replaces comments, and string contents unless kept, with spaces. Newlines and offsets stay."""
    out, i, n = [], 0, len(text)
    while i < n:
        # Only a slash, a quote, or a raw string's `r` can start what is blanked: the text up to
        # the next one is copied whole. At that position the checks below are the same as ever.
        if not (m := TRIGGER.search(text, i)):
            out.append(text[i:])
            break
        if m.start() > i:
            out.append(text[i:m.start()])
            i = m.start()
        c, d = text[i], text[i + 1] if i + 1 < n else ""
        if c == "/" and d == "/":
            j = text.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif c == "/" and d == "*":
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out.append(re.sub(r"[^\n]", " ", text[i:j]))
            i = j
        elif (m := re.match(r'(?<![\w])b?r(#*)"', text[i:i + 12])) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            close = '"' + m.group(1)
            j = text.find(close, i + m.end())
            j = n if j < 0 else j + len(close)
            out.append(text[i:j] if keep_strings else re.sub(r"[^\n]", " ", text[i:j]))
            i = j
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[i:j + 1] if keep_strings else '"' + re.sub(r"[^\n]", " ", text[i + 1:j]) + '"')
            i = j + 1
        elif c == "'" and (m := re.match(r"'(\\.[^']*|[^\\'])'", text[i:i + 14])):
            out.append(" " * m.end())
            i += m.end()
        else:
            out.append(c)
            i += 1
    return "".join(out)


def blank_one_at_a_time(text, keep_strings=False):
    """blank_comments_and_strings as it was, one character at a time: the self-test's oracle."""
    out, i, n = [], 0, len(text)
    while i < n:
        c, d = text[i], text[i + 1] if i + 1 < n else ""
        if c == "/" and d == "/":
            j = text.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif c == "/" and d == "*":
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out.append(re.sub(r"[^\n]", " ", text[i:j]))
            i = j
        elif (m := re.match(r'(?<![\w])b?r(#*)"', text[i:i + 12])) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            close = '"' + m.group(1)
            j = text.find(close, i + m.end())
            j = n if j < 0 else j + len(close)
            out.append(text[i:j] if keep_strings else re.sub(r"[^\n]", " ", text[i:j]))
            i = j
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[i:j + 1] if keep_strings else '"' + re.sub(r"[^\n]", " ", text[i + 1:j]) + '"')
            i = j + 1
        elif c == "'" and (m := re.match(r"'(\\.[^']*|[^\\'])'", text[i:i + 14])):
            out.append(" " * m.end())
            i += m.end()
        else:
            out.append(c)
            i += 1
    return "".join(out)


# The pieces Rust source is cut from where comments and literals start and end, nested and broken.
TRICKY = ["/", "*", "//", "/*", "*/", '"', "'", "\\", "\\\"", "r", "b", "br", "r#", "#", '"#',
          "x", "_", "a1", " ", "\n", "'a'", "'\\n'", "'ab", "&'a", "r\"", "r#\"", "br#\""]


def self_test():
    """The fast scan blanks exactly what the one-character-at-a-time scan did, on random tricky text."""
    import random
    rng, bad = random.Random(20261120), 0
    for case in range(4000):
        text = "".join(rng.choice(TRICKY) for _ in range(rng.randint(0, 40)))
        for keep in (False, True):
            if blank_comments_and_strings(text, keep) != blank_one_at_a_time(text, keep):
                bad += 1
                print(f"boundaries: case {case} (keep_strings={keep}) differs from the oracle: {text!r}", file=sys.stderr)
    # The test can fail: an oracle that blanked nothing would differ.
    if blank_one_at_a_time("a // b", False) == "a // b":
        print("boundaries: the oracle blanks nothing", file=sys.stderr)
        bad += 1
    if bad:
        sys.exit(1)
    print("boundaries: the fast scan matches the per-character oracle on 4000 tricky cases")


def blank_gated_items(text):
    """Blanks comments and strings, and each item under #[cfg(test)] or a cfg on alloc or std."""
    code = blank_comments_and_strings(text)
    out = list(code)
    for m in FEATURE_GATE.finditer(blank_comments_and_strings(text, keep_strings=True)):
        depth, j = 0, code.index("]", m.end()) + 1
        while j < len(code):
            c = code[j]
            if c in "{([":
                depth += 1
            elif c in "})]":
                depth -= 1
                if depth == 0 and c == "}":
                    j += 1
                    break
            elif depth == 0 and (c == ";" or (c == "," and not ITEM_KEYWORD.search(code, m.end(), j))):
                j += 1
                break
            j += 1
        for k in range(m.start(), min(j, len(code))):
            if code[k] != "\n":
                out[k] = " "
    return "".join(out)


def rust_files(base):
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d not in ("target", ".git")]
        for name in filenames:
            if name.endswith(".rs"):
                yield os.path.join(dirpath, name)


def cargo_metadata(root):
    done = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1",
         "--manifest-path", os.path.join(root, "Cargo.toml")],
        capture_output=True, text=True)
    if done.returncode != 0:
        report("cargo-metadata", "Cargo.toml", 0, done.stderr.strip())
        return {"packages": []}
    return json.loads(done.stdout)


def check_core_deps(root, packages):
    core_root = os.path.realpath(os.path.join(root, "core")) + os.sep
    for pkg in packages:
        manifest = os.path.realpath(pkg["manifest_path"])
        if not manifest.startswith(core_root):
            continue
        for dep in pkg["dependencies"]:
            path = dep.get("path")
            if not path:
                continue
            target = rel(os.path.realpath(root), os.path.realpath(path))
            if target.split(os.sep)[0] in ("backends", "languages", "service"):
                report("core-deps", rel(root, manifest), 0, f"depends on {target}")


def check_no_lemnos(root, packages):
    for pkg in packages:
        for dep in pkg["dependencies"]:
            source = dep.get("source") or ""
            if dep["name"] in SHM_CRATES and shm_source(source):
                continue
            if dep["name"].lower().startswith("lemnos") or "lemnos" in source.lower():
                report("no-lemnos", rel(root, pkg["manifest_path"]), 0, f"depends on {dep['name']}")


def shm_source(source):
    """True for the one source the shared-memory crates may come from."""
    return source == f"git+{SHM_URL}?rev={SHM_REV}"


def check_core_names(root):
    core = os.path.join(root, "core")
    for dirpath, dirnames, filenames in os.walk(core):
        dirnames[:] = [d for d in dirnames if d != "target"]
        for name in dirnames + filenames:
            stem = name.rsplit(".", 1)[0]
            if {p.lower() for p in re.split(r"[_-]", stem)} & HARDWARE_WORDS:
                report("core-names", rel(root, os.path.join(dirpath, name)), 0, f"named {name}")
    for path in rust_files(core):
        code = blank_comments_and_strings(open(path, encoding="utf-8").read())
        for lineno, line in enumerate(code.splitlines(), 1):
            for ident in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", line):
                if {p.lower() for p in ident.split("_")} & HARDWARE_WORDS:
                    report("core-names", rel(root, path), lineno, f"identifier {ident}")


def unsafe_allowed(crate):
    if crate in UNSAFE_ALLOWED:
        return True
    parts = crate.split("/")
    return len(parts) == 2 and parts[0] in ("backends", "languages") and parts[1].endswith("-sys")


def crate_dirs(root):
    for folder in GLOB_FOLDERS:
        for path in sorted(glob.glob(os.path.join(root, folder, "*"))):
            if os.path.isdir(path):
                yield rel(root, path)


def check_unsafe(root):
    for crate in crate_dirs(root):
        base = os.path.join(root, crate)
        allowed = unsafe_allowed(crate)
        for path in rust_files(base):
            source = open(path, encoding="utf-8").read()
            code = blank_comments_and_strings(source)
            lines = source.splitlines()
            for lineno, line in enumerate(code.splitlines(), 1):
                if not re.search(r"\bunsafe\b", line):
                    continue
                if re.search(r"\bunsafe\s+(extern\s+\"\s*\"\s+)?fn\s*\(", line) or "unsafe_code" in line:
                    continue
                if not allowed:
                    report("unsafe", rel(root, path), lineno, "unsafe outside the allowed crates")
                elif not any("SAFETY" in l or "# Safety" in l for l in lines[max(0, lineno - 4):lineno]):
                    report("unsafe", rel(root, path), lineno, "no SAFETY comment within three lines above")
        lib = os.path.join(base, "src", "lib.rs")
        if not allowed and os.path.exists(lib) and "#![forbid(unsafe_code)]" not in open(lib, encoding="utf-8").read():
            report("unsafe", rel(root, lib), 1, "missing #![forbid(unsafe_code)]")


def check_heap_free(root, packages, build):
    for pkg in packages:
        marker = (pkg.get("metadata") or {}).get("daedalus") or {}
        if not marker.get("heap_free"):
            continue
        src = os.path.join(os.path.dirname(pkg["manifest_path"]), "src")
        clean = True
        for path in rust_files(src):
            if os.sep + "bin" + os.sep in path[len(src):]:
                continue
            text = open(path, encoding="utf-8").read()
            if GATED_FILE.search(blank_comments_and_strings(text, keep_strings=True)):
                continue
            code = blank_gated_items(text)
            for lineno, line in enumerate(code.splitlines(), 1):
                if m := HEAP_TOKENS.search(line):
                    clean = False
                    report("heap-free", rel(root, path), lineno, f"uses {m.group(0)}")
        if not (clean and build):
            continue
        for target in HEAP_FREE_TARGETS:
            done = subprocess.run(
                ["cargo", "build", "-q", "--manifest-path", pkg["manifest_path"], "-p", pkg["name"],
                 "--no-default-features", "--target", target],
                capture_output=True, text=True)
            if done.returncode != 0:
                report("heap-free", rel(root, pkg["manifest_path"]), 0, f"does not build for {target}: {done.stderr.strip()}")


def check_gpu_default(root):
    """Cargo's runs see only software GPU adapters: the repo's .cargo/config.toml says so.

    A developer's shell can still set DAEDALUS_GPU_ADAPTERS to hardware or any, which overrides
    the [env] value; the rule is that the repo's default is software.
    """
    path = ".cargo/config.toml"
    try:
        with open(os.path.join(root, path), "rb") as f:
            config = tomllib.load(f)
    except FileNotFoundError:
        report("gpu-default", path, 0, "missing: cargo runs would see a hardware GPU")
        return
    except tomllib.TOMLDecodeError as error:
        report("gpu-default", path, 0, f"does not parse: {error}")
        return
    value = config.get("env", {}).get("DAEDALUS_GPU_ADAPTERS")
    if value != "software":
        report("gpu-default", path, 0, f"[env] DAEDALUS_GPU_ADAPTERS is {value!r}, not \"software\"")


def check_glob_folders(root):
    for folder in GLOB_FOLDERS:
        base = os.path.join(root, folder)
        if not os.path.isdir(base):
            continue
        for name in sorted(os.listdir(base)):
            path = os.path.join(base, name)
            if os.path.isdir(path):
                if not os.path.exists(os.path.join(path, "Cargo.toml")):
                    report("glob-folders", rel(root, path), 0, "directory is not a crate")
            elif name != "README.md":
                report("glob-folders", rel(root, path), 0, "only README.md may sit directly here")


def check_tests_listed(root):
    """A crate that lists its own tests (`autotests = false`) lists every one of them.

    Each file directly under tests/ is a `[[test]]` of its own, or a module another test file brings
    in with `#[path = "..."]` or `mod name;`. A file in neither would never be built or run.
    """
    for crate in crate_dirs(root):
        base = os.path.join(root, crate)
        tests = os.path.join(base, "tests")
        try:
            with open(os.path.join(base, "Cargo.toml"), "rb") as f:
                manifest = tomllib.load(f)
        except (FileNotFoundError, tomllib.TOMLDecodeError):
            continue
        if manifest.get("package", {}).get("autotests") is not False or not os.path.isdir(tests):
            continue
        listed = {os.path.normpath(t.get("path", f"tests/{t.get('name')}.rs")) for t in manifest.get("test", [])}
        files = sorted(f for f in os.listdir(tests) if f.endswith(".rs"))
        for name in files:
            with open(os.path.join(tests, name)) as f:
                source = f.read()
            for found in re.finditer(r'#\[path\s*=\s*"([^"]+)"\]', source):
                listed.add(os.path.normpath(os.path.join("tests", found.group(1))))
            for found in re.finditer(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(?:r#)?(\w+)\s*;", source, re.M):
                listed.add(os.path.join("tests", found.group(1) + ".rs"))
        for name in files:
            if os.path.join("tests", name) not in listed:
                report("tests-listed", rel(root, os.path.join(tests, name)), 0,
                       "not a [[test]] in Cargo.toml nor a module of one: it would never run")


def tracked_files(root):
    done = subprocess.run(["git", "-C", root, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "."],
                          capture_output=True, text=True)
    return [p for p in done.stdout.split("\0") if p]


# The layers that must stay general. A sister project's name is refused there, and allowed
# everywhere else, where a name may be what makes the thing work (a driver, a test, a recipe).
GENERAL_LAYERS = ("core/", "backends/")


def names_exempt(path):
    return not path.startswith(GENERAL_LAYERS)


def check_names(root):
    for path in tracked_files(root):
        if names_exempt(path):
            continue
        full = os.path.join(root, path)
        if not os.path.isfile(full):
            continue
        try:
            text = open(full, encoding="utf-8").read()
        except UnicodeDecodeError:
            continue
        pins = os.path.basename(path) in ("Cargo.toml", "Cargo.lock")
        for lineno, line in enumerate(text.splitlines(), 1):
            if pins and SHM_URL in line and SHM_REV in line:
                line = line.replace(SHM_URL, "")
            if m := PRODUCT_NAMES.search(line):
                report("names", path, lineno, f"names {m.group(0)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    parser.add_argument("--no-build", action="store_true", help="skip the heap-free target builds")
    parser.add_argument("--self-test", action="store_true", help="check the fast scan against its oracle")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = os.path.abspath(args.root)
    packages = cargo_metadata(root)["packages"]
    check_core_deps(root, packages)
    check_no_lemnos(root, packages)
    check_core_names(root)
    check_unsafe(root)
    check_heap_free(root, packages, not args.no_build)
    check_glob_folders(root)
    check_gpu_default(root)
    check_names(root)
    check_tests_listed(root)
    for rule, path, line, detail in violations:
        print(f"{rule}: {path}:{line}: {detail}")
    sys.exit(1 if violations else 0)


main()
