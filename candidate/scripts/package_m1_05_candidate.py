"""Package this isolated candidate; no Git repository or remote publication."""
import difflib
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile

ROOT = Path(__file__).resolve().parents[1]


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    provenance = json.loads((ROOT / "PROVENANCE.json").read_text())
    baseline = provenance["source_files_sha256"]
    files = {str(p.relative_to(ROOT)): p.read_bytes() for p in sorted(ROOT.rglob("*"))
             if p.is_file() and "artifacts" not in p.relative_to(ROOT).parts
             and "__pycache__" not in p.parts}
    changed = [n for n, h in baseline.items() if n not in files or digest(files[n]) != h]
    if changed:
        raise SystemExit("Original export changed; refusing additive package: " + ", ".join(changed))
    added = sorted(set(files) - set(baseline))
    patch = "".join("".join(difflib.unified_diff([], files[n].decode().splitlines(keepends=True),
                                                fromfile="/dev/null", tofile="b/" + n)) for n in added)
    manifest = {"declared_revision": provenance["declared_revision"], "authentic_git_head": None,
                "baseline_files_unchanged": len(baseline), "added_files": added, "modified_files": [],
                "files_sha256": {n: digest(data) for n, data in sorted(files.items())}}
    artifacts = ROOT / "artifacts"
    artifacts.mkdir(exist_ok=True)
    (artifacts / "candidate.patch").write_text(patch)
    (artifacts / "file-hashes.json").write_text(json.dumps(manifest, indent=2) + "\n")
    packed = dict(files)
    for n in ("candidate.patch", "file-hashes.json"):
        packed["artifacts/" + n] = (artifacts / n).read_bytes()
    archive = artifacts / "candidate-review.tar.gz"
    with archive.open("wb") as out, gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as tar:
            for name, data in sorted(packed.items()):
                info = tarfile.TarInfo("gor-m1-05-candidate-20261011/" + name)
                info.size, info.mode, info.mtime = len(data), 0o644, 0
                tar.addfile(info, io.BytesIO(data))
    # Independently read back every archive member and compare exact file bytes.
    with tarfile.open(archive) as tar:
        observed = {m.name.split("/", 1)[1]: tar.extractfile(m).read() for m in tar.getmembers()}
    if observed != packed:
        raise SystemExit("Archive readback mismatch")
    sums = {n: digest((artifacts / n).read_bytes())
            for n in ("candidate.patch", "candidate-review.tar.gz", "file-hashes.json")}
    (artifacts / "SHA256SUMS").write_text("".join(f"{h}  {n}\n" for n, h in sums.items()))
    print(json.dumps({"added_files": added, "unchanged_baseline_files": len(baseline),
                      "archive_members_verified": len(packed), "artifact_sha256": sums}, indent=2))


if __name__ == "__main__":
    main()
