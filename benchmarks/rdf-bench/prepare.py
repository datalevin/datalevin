"""Prepare the two upstream basic graph pattern workloads, without timing."""
import argparse
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

WAT = "https://dsg.uwaterloo.ca/watdiv/"
WD_REV = "6767ee2612ad0cde510c3e2791f4ad7acf7794ab"
WD = f"https://raw.githubusercontent.com/MillenniumDB/WDBench/{WD_REV}/Queries/"
WD_ARCHIVE = "truthy_direct_properties.nt.bz2"
WD_SHA256 = "0239d18eda11a7de05ee525918c1ecc49d92a6a55db0a8d51a87eff37526475e"
WD_ORACLE = "8371dbfbcb169b6364d6ef37f3a501365a955d4685384a224f4549bb71680ca4"
WD_CASES = {f"single/{i}" for i in (37, 41, 42)} | {
    f"multiple/{i}" for i in (42, 52, 61, 119, 130, 131, 134, 164, 165, 186,
                               195, 202, 328, 382, 427, 658, 680)}
SOURCES = {
    "wat.tar": (WAT + "watdiv_v06.tar",
        "fb8d930b74b3fbc8f948101bfaf658a90d2f74002f1fefda465c45ffd33a71d2"),
    "wat.bz2": (WAT + "watdiv.10M.tar.bz2",
        "1d0a8a4725c98974eb7347ce3e6d9cab44f9f40389589809674254151b745af6"),
    "single_bgps.txt": (WD + "single_bgps.txt",
        "9cc37e9fab345adde151f04c3596c26cd716c049f1141cfb232f6cdfee53aa24"),
    "multiple_bgps.txt": (WD + "multiple_bgps.txt",
        "eda026a5b75018ce0c425d555bf357ddc3af361311ca7d84d9c8fb5ca583d348"),
}


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as src:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def source(cache, name):
    url, checksum = SOURCES[name]
    path = cache / name
    if not path.exists():
        cache.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(path.suffix + ".part")
        subprocess.run(["curl", "-fLsS", "--retry", "2", url, "-o", part],
                       check=True)
        if digest(part) != checksum:
            raise ValueError(f"Unexpected download from {url}")
        part.replace(path)
    if digest(path) != checksum:
        raise ValueError(f"Checksum mismatch for {path}")
    return path


def triples(body):
    tokens = body.split()
    if len(tokens) % 4 or set(tokens[3::4]) != {"."}:
        raise ValueError(body)
    return [tokens[i:i + 3] for i in range(0, len(tokens), 4)]


def watdiv(cache):
    with tarfile.open(source(cache, "wat.tar")) as archive:
        def read(name):
            return archive.extractfile("watdiv/" + name).read().decode()

        model = read("model/wsdbm-data-model.txt")
        ns = dict(re.findall(r"#namespace\s+(\w+)=(\S+)", model))

        def expand(term):
            if ":" not in term:
                return term
            prefix, local = term.split(":")
            return f"<{ns[prefix]}{local}>"

        for family, n in [("C", 3), ("S", 7), ("F", 5), ("L", 5)]:
            for i in range(1, n + 1):
                key = f"{family}{i}"
                query = read(f"testsuite/{key}.txt")
                head, body = query.split("WHERE")
                rows = triples(body.strip()[1:-1])
                case = dict(id=key, select=head.split("SELECT")[1].split(),
                            where=[list(map(expand, row)) for row in rows])
                if "#mapping" in head:
                    _, param, kind, _ = head.splitlines()[0].split()
                    case.update(param=f"%{param}%", prefix=expand(kind)[:-1])
                split = {"C1", "F1", "L1", "S1"}
                reserved = {"C2", "F3", "L5", "S4"}
                case["split"] = ("calibration" if key in split else
                                 "reserved" if key in reserved else "dev")
                yield case


def shape(rows):
    # Coarsen the structure deliberately. Neither renaming variables nor
    # permuting clauses nor changing a constant can change the split.
    use = defaultdict(list)
    for row in rows:
        for pos, term in enumerate(row):
            if term.startswith("?"):
                use[term].append(str(pos))
    roles = {v: "".join(sorted(pos)) for v, pos in use.items()}
    return " ".join(sorted("/".join(roles.get(t, "-") for t in row)
                           for row in rows))


def wdbench(cache):
    for family, count in [("single", 280), ("multiple", 681)]:
        path = source(cache, f"{family}_bgps.txt")
        lines = path.read_text().splitlines()
        if len(lines) != count:
            raise ValueError(f"Incomplete {family} inventory")
        for i, line in enumerate(lines, 1):
            number, body = line.split(",", 1)
            if int(number) != i:
                raise ValueError(f"Unexpected query ID {number}")
            rows = triples(body)
            group = shape(rows)
            bucket = int(hashlib.sha256(group.encode()).hexdigest(), 16) % 5
            split = {0: "reserved", 1: "calibration"}.get(bucket, "dev")
            cols = sorted({t for row in rows for t in row if t[0] == "?"})
            yield dict(id=f"{family}/{i}", select=cols, where=rows,
                       group=group, split=split)


def wat_data(cache, path, full):
    with tarfile.open(source(cache, "wat.bz2"), "r|bz2") as archive:
        with path.open("wb") as out:
            for member in archive:
                if member.isfile() and member.name.endswith(".nt"):
                    for line in archive.extractfile(member):
                        # Keep all facts for the first 1000 IDs of each type.
                        subject = line.split(b"\t", 1)[0]
                        if full or re.search(rb"[^0-9]\d{1,3}>$", subject):
                            out.write(line)
    if not path.stat().st_size:
        raise ValueError("Missing WatDiv N-Triples")


def normalize(src, graph):
    """Deduplicate parsed statements globally, including across load batches."""
    if src.resolve() == graph.resolve():
        raise ValueError(
            "Use a separate output directory for the prepared graph")
    with tempfile.TemporaryDirectory(dir=graph.parent.resolve()) as tmp:
        subprocess.run(["clojure", "-M:prepare", "normalize",
                        str(src.resolve()), tmp],
                       cwd=Path(__file__).resolve().parent, check=True)
        (Path(tmp) / "graph.nt").replace(graph)


def matching_values(cases, graph):
    with tempfile.TemporaryDirectory(dir=graph.parent.resolve()) as tmp:
        root = Path(tmp)
        (root / "cases.json").write_text(json.dumps(cases))
        subprocess.run(["clojure", "-M:prepare", "matches",
                        str(graph.resolve()), tmp],
                       cwd=Path(__file__).resolve().parent, check=True)
        return json.loads((root / "matches.json").read_text())


def bind(cases, path, matches=None):
    # Count postings for the parameterized position in each template.
    counts = defaultdict(Counter)
    by_pred = defaultdict(list)
    for case in cases:
        if "param" in case:
            for row in case["where"]:
                if case["param"] in row:
                    by_pred[row[1]].append((row.index(case["param"]),
                                            case["prefix"], case["id"]))
    with path.open() as src:
        for line in src:
            row = line.split(None, 3)
            if len(row) < 3:
                continue
            for pos, prefix, name in by_pred.get(row[1], ()):
                if row[pos].startswith(prefix):
                    counts[name][row[pos]] += 1
    for case in cases:
        if "param" not in case:
            yield case
            continue
        name = case["id"]
        freq = counts[name]
        if len(freq) < 2:
            raise ValueError(f"Need two bindings for {name}")
        ordered = sorted(freq, key=lambda x: (freq[x], x))
        low, high = ordered[0], ordered[-1]
        for label, value in [("a", low), ("b", high), ("a2", low)]:
            yield dict(case, id=f"{name}/{label}", value=value,
                       degree=freq[value])
        if matches is None:
            continue
        valid = set(matches[name])
        viable = [v for v in ordered if v in valid]
        if not viable:
            print(name, "no nonempty bindings")
            continue
        if freq[viable[0]] == freq[viable[-1]]:
            print(name, "one nonempty degree", freq[viable[0]])
        if [low, high] == [viable[0], viable[-1]]:
            continue
        if len(viable) == 1:
            if viable[0] not in (low, high):
                yield dict(case, id=f"{name}/match", value=viable[0],
                           degree=freq[viable[0]], nonempty=True)
            continue
        for label, value in [("a", viable[0]), ("b", viable[-1]),
                             ("a2", viable[0])]:
            yield dict(case, id=f"{name}/match/{label}", value=value,
                       degree=freq[value], nonempty=True)


def witnesses(cases, path):
    # A deterministic execution fixture, never a substitute for Wikidata.
    lines = set()
    for i, case in enumerate(cases):
        for k in range(1 + i % 4):
            def term(t):
                return f"<urn:wd:{i}:{k}:{t[1:]}>" if t[0] == "?" else t

            for row in case["where"]:
                lines.add(" ".join(map(term, row)) + " .\n")
    path.write_text("".join(sorted(lines)))


def snapshot_oracle(root, cases):
    """Keep RDF term identity and multiplicity, ignoring ARQ row order."""
    terms = []
    with (root / "term-ids.tsv").open(encoding="utf-8") as src:
        for line in src:
            number, term = line.rstrip("\n").split("\t", 1)
            terms.append([int(number), term])
    answers = []
    for case in cases:
        name = case["id"].replace("/", "-") + "-arq.json"
        rows = json.loads((root / "results" / name).read_bytes())
        answers.append([case["id"], sorted(rows)])
    return json.dumps(dict(terms=sorted(terms), answers=answers),
                      separators=(",", ":")).encode()


def prepare_snapshot(root, out, cases):
    if {c["id"] for c in cases} != WD_CASES:
        raise ValueError("WDBench snapshot requires the pinned dev cases")
    if root.name == WD_ARCHIVE:
        root = root.parent
    store = root / "store"
    if not (store / "data.mdb").is_file():
        raise ValueError(f"Expected a preloaded WDBench bundle in {root}")
    if any(out.iterdir()):
        raise ValueError("Use an empty output directory for the snapshot")
    oracle = snapshot_oracle(root, cases)
    if hashlib.sha256(oracle).hexdigest() != WD_ORACLE:
        raise ValueError("WDBench dictionary or Jena answers changed")
    if digest(root / WD_ARCHIVE) != WD_SHA256:
        raise ValueError("Unexpected WDBench archive")
    # Opening the database can write metadata. Clone only the closed store's
    # data and version marker, never the live locks or the source directory.
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        target = Path(tmp) / "store"
        target.mkdir()
        copy = ["cp", "-c"] if sys.platform == "darwin" else ["cp"]
        subprocess.run([*copy, store / "data.mdb", store / "VERSION", target],
                       check=True)
        target.rename(out / "store")
    (out / "answers.json").write_bytes(oracle)
    return dict(encoding="wdbench-ids-v1", triples=1253567798,
                answers="answers.json", sha256=WD_ORACLE,
                source_sha256=WD_SHA256, synthetic=False)


def prepare(args):
    wd = args.suite == "wdbench"
    if args.profile == "snapshot" and (not wd or args.split != "dev"):
        raise ValueError("The snapshot profile requires WDBench dev")
    all_cases = list((wdbench if wd else watdiv)(args.cache))
    cases = [c for c in all_cases if c["split"] == args.split]
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    graph = out / "graph.nt"
    if not args.profile:
        args.profile = "release" if wd else "study"
    if wd and args.profile == "study":
        raise ValueError("Use release, snapshot or full for WDBench")
    if args.profile == "release" and args.split != "dev":
        raise ValueError("Release comparisons use development queries only")
    if wd and args.profile == "release":
        # Include a representative of each development shape.
        cases = list({c["group"]: c for c in cases}.values())
    if args.profile == "snapshot":
        cases = [c for c in cases if c["id"] in WD_CASES]
        extra = prepare_snapshot(args.data or args.cache / "wdbench", out,
                                 cases)
    elif args.data:
        normalize(args.data, graph)
    else:
        if wd:
            if args.profile != "release":
                raise ValueError("Supply the WDBench snapshot via --data")
            witnesses(cases, graph)
        else:
            wat_data(args.cache, graph, args.profile == "full")
    if not wd:
        viable = (None if args.profile == "release" else
                  matching_values(cases, graph))
        cases = list(bind(cases, graph, viable))
    if not cases:
        raise ValueError("No cases selected")
    inventory = {c["id"]: c["split"] for c in all_cases}
    manifest = dict(suite=args.suite, split=args.split, profile=args.profile)
    if args.profile == "snapshot":
        manifest.update(extra, inventory=inventory, cases=cases)
    else:
        manifest.update(graph="graph.nt", sha256=digest(graph),
                        inventory=inventory, cases=cases,
                        synthetic=wd and not args.data)
        if args.data:
            manifest["encoding"] = "rdf-terms-v1"
            manifest["source_sha256"] = digest(args.data)
        elif args.profile != "release":
            manifest["encoding"] = "ntriples"
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(args.suite, Counter(inventory.values()), len(cases), "cases", out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["wdbench", "watdiv"])
    parser.add_argument("out", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(".cache"))
    parser.add_argument("--data", type=Path,
                        help="N-Triples file or preloaded snapshot directory")
    parser.add_argument("--split", choices=["dev", "calibration", "reserved"],
                        default="dev")
    parser.add_argument("--profile",
                        choices=["release", "study", "full", "snapshot"])
    prepare(parser.parse_args())
