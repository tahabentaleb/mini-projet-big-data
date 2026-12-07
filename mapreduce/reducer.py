#!/usr/bin/env python3

import csv
import sys


def emit_summary(writer, source, puzzle_count, total_instructions):
    avg_instructions = total_instructions / puzzle_count
    writer.writerow([source, puzzle_count, total_instructions, f"{avg_instructions:.2f}"])


def main():
    reader = csv.reader(sys.stdin, delimiter="\t")
    writer = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")

    current_source = None
    puzzle_count = 0
    total_instructions = 0

    for row in reader:
        if len(row) < 2:
            continue

        source = row[0].strip()
        try:
            instructions = int(row[1].strip())
        except ValueError:
            continue

        if source == current_source:
            puzzle_count += 1
            total_instructions += instructions
        else:
            if current_source is not None:
                emit_summary(writer, current_source, puzzle_count, total_instructions)
            current_source = source
            puzzle_count = 1
            total_instructions = instructions

    if current_source is not None:
        emit_summary(writer, current_source, puzzle_count, total_instructions)


if __name__ == "__main__":
    main()
