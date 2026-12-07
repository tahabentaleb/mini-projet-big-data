#!/usr/bin/env python3

import csv
import sys


def main():
    reader = csv.DictReader(sys.stdin)
    writer = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")

    for row in reader:
        source = (row.get("source") or "").strip()
        instructions_raw = (row.get("instructions") or "").strip()

        if not source or not instructions_raw:
            continue

        try:
            instructions = int(instructions_raw)
        except ValueError:
            continue

        writer.writerow([source, instructions])


if __name__ == "__main__":
    main()
