"""Compare actual wire cases to explicit expected field choices. Run in disposable scratch."""
from pathlib import Path
import csv


def read(name):
    data = Path(name).read_bytes()
    return data.decode("utf-16" if data.startswith(b"\xff\xfe") else "utf-8").splitlines()


before = read("pre.txt")
after = read("post.txt")
expected = {
    "A": 100, "B": 99, "AB": 100, "ABC": 102, "BAC": 102, "BCA": 102,
    "CAB": 102, "CBA": 102, "ACB": 102, "ABBC": 102, "ABF": 100, "ACA": 102,
    "ACG": 103, "ABO": 100, "ABK": 100, "AC": 102,
}
excluded = {
    "ABD": "CONFLICT", "ABE": "CONFLICT", "ABCW": "CLOCK_REGRESSION",
    "N": "BINDING_MISMATCH", "NB": "AMBIGUOUS_SOURCE", "X": "NO_GRANT", "AX": "AMBIGUOUS_SOURCE",
}
remaining = {(k, mode) for k in expected | excluded for mode in ("HYBRID", "DHAN_ONLY")}
with Path("selection.tsv").open("w", encoding="utf8", newline="") as fp:
    writer = csv.writer(fp, delimiter="\t", lineterminator="\n")
    writer.writerow(["capture", "mode", "baselineStatus", "before", "expectedR1", "status",
                     "after", "reviewed", "oi", "volume", "book"])
    for original, candidate in zip(before, after, strict=True):
        a, mode, status, previous, *_ = original.split()
        k, n, result, price, rest = candidate.split(" ", 4)
        reviews, fields = rest.split("] ")
        assert (a, mode) == (k, n)
        remaining.remove((k, n))
        forecast = str(expected[k]) if k in expected else "151" if n == "HYBRID" else "-"
        assert price == forecast
        assert result == ("PREFERRED" if k in expected else "FALLBACK" if n == "HYBRID" else excluded[k])
        if k in excluded:
            assert excluded[k] in reviews
        if k == "ABO":
            assert "OI=PREFERRED" in fields
        if k == "ABK":
            assert "BOOK=PREFERRED" in fields
        if k in ("AB", "ABC"):
            assert status == ("FALLBACK" if mode == "HYBRID" else "CLOCK_REGRESSION")
        writer.writerow([k, n, status, previous, forecast, result, price, reviews[1:], *fields.split()])
assert not remaining
print(len(after), "matched serialized selections")
