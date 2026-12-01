"""Write sample inputs for trying the pipeline: good files and deliberately broken ones.

    uv run python scripts/generate_sample_data.py --out samples
    uv run python scripts/generate_sample_data.py --out samples --big-mb 100   # also a ~100 MB CSV

Each broken file exercises one failure path the pipeline must handle without damage:
  broken_ragged.csv      a row with the wrong number of fields  -> validate fails with the line
  broken_quote.csv       an unclosed quote                      -> validate fails
  broken_encoding.csv    bytes that are not UTF-8               -> validate fails
  broken_json.json       a JSON object, not an array            -> refused at upload (415/422)
"""

import argparse
import gzip
import io
import json
import zipfile
from pathlib import Path

NAMES = ["bob", "ann", "cat", "dan", "eve", "fay", "gus", "hal"]


def people_rows(count: int) -> list[list[str]]:
    return [
        [f"{NAMES[i % len(NAMES)]}{i}", f"{NAMES[i % len(NAMES)]}{i}@example.com", str(18 + i % 60)]
        for i in range(count)
    ]


def csv_text(rows: list[list[str]], header=("name", "email", "age")) -> str:
    lines = [",".join(header)] + [",".join(row) for row in rows]
    return "\n".join(lines) + "\n"


def write_big_csv(path: Path, size_mb: int) -> int:
    target = size_mb * 1024 * 1024
    count = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("name,email,age\n")
        while f.tell() < target:
            f.writelines(
                f"{NAMES[i % 8]}{count + i},{NAMES[i % 8]}{count + i}@example.com,{18 + i % 60}\n"
                for i in range(50_000)
            )
            count += 50_000
    return count


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--out", type=Path, default=Path("samples"))
    parser.add_argument("--rows", type=int, default=200)
    parser.add_argument("--big-mb", type=int, default=0, help="also write a CSV of this size (MB)")
    args = parser.parse_args()
    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)

    rows = people_rows(args.rows)
    written: list[tuple[str, int]] = []

    def save(name: str, data: bytes) -> None:
        (out / name).write_bytes(data)
        written.append((name, len(data)))

    save("people.csv", csv_text(rows).encode())
    save("people_semicolon.csv", csv_text(rows).replace(",", ";").encode())
    save("people_bom.csv", b"\xef\xbb\xbf" + csv_text(rows).encode())
    save(
        "people.json",
        json.dumps([{"name": r[0], "email": r[1], "age": int(r[2])} for r in rows]).encode(),
    )
    save("people.csv.gz", gzip.compress(csv_text(rows).encode()))

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("people.csv", csv_text(rows))
    save("people.zip", buffer.getvalue())

    save(
        "broken_ragged.csv",
        (b"name,email,age\nbob,bob@x.com,30\nann,ann@x.com\ncat,cat@x.com,45\n"),
    )
    save(
        "broken_quote.csv",
        b'name,email,age\nbob,bob@x.com,30\n"ann,ann@x.com,25\ncat,cat@x.com,45\n',
    )
    save("broken_encoding.csv", b"name,email,age\nbob,bob@x.com,30\n\xff\xfe,ann@x.com,25\n")
    save("broken_json.json", b'{"name": "bob", "age": 30}\n')

    if args.big_mb:
        big = out / f"big_{args.big_mb}mb.csv"
        count = write_big_csv(big, args.big_mb)
        written.append((big.name, big.stat().st_size))
        print(f"  ({count:,} data rows in {big.name})")

    for name, size in written:
        print(f"{size:>12,}  {out / name}")


if __name__ == "__main__":
    main()
