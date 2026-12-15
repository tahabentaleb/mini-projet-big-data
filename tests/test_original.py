#!/usr/bin/env python3
"""Real tests for the ORIGINAL project code, unchanged.

Run from the project root:  python3 tests/test_original.py
Prints one PASS/FAIL line per check. The known mapper split bug is
reported as KNOWN BUG and does not fail the run.
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MAPPER = ROOT / "mapreduce" / "mapper.py"
REDUCER = ROOT / "mapreduce" / "reducer.py"
SPARK_SCRIPT = ROOT / "pyspark_part" / "spark_analysis.py"
DATASET = ROOT / "Santa-2026" / "sources.csv"

failures = []


def check(name, condition, detail=""):
    if condition:
        print("PASS " + name)
    else:
        print("FAIL " + name + (" -> " + detail if detail else ""))
        failures.append(name)


def run_script(script, text):
    result = subprocess.run(
        [sys.executable, str(script)],
        input=text, capture_output=True, text=True,
    )
    return result


def pipeline(csv_text):
    mapped = run_script(MAPPER, csv_text)
    lines = sorted(mapped.stdout.strip().split("\n"))
    reduced = run_script(REDUCER, "\n".join(lines) + "\n")
    return mapped.stdout, reduced.stdout


# 1. Mapper with header, normal rows
tiny = (
    "id,instructions,source\n"
    "scored_0001,10,alpha\n"
    "scored_0002,20,alpha\n"
    "scored_0003,7,beta\n"
)
out = run_script(MAPPER, tiny).stdout
check("mapper basic with header",
      out == "alpha\t10\nalpha\t20\nbeta\t7\n", repr(out))

# 2. Mapper with a quoted source containing a comma, plus bad rows
tricky = (
    "id,instructions,source\n"
    'scored_0004,5,"gamma, with comma"\n'
    "scored_0005,not-a-number,alpha\n"
    "scored_0006,9,\n"
)
out = run_script(MAPPER, tricky).stdout
check("mapper quoted comma source, bad rows skipped",
      out == "gamma, with comma\t5\n", repr(out))

# 3. Reducer aggregation on sorted input
out = run_script(REDUCER, "alpha\t10\nalpha\t20\nbeta\t7\n").stdout
check("reducer count total average",
      out == "alpha\t2\t30\t15.00\nbeta\t1\t7\t7.00\n", repr(out))

# 4. Full pipeline on the real dataset
mapped, reduced = pipeline(DATASET.read_text(encoding="utf-8"))
mapped_lines = mapped.strip().split("\n")
reduced_lines = reduced.strip().split("\n")
check("real dataset mapper emits 1000 lines", len(mapped_lines) == 1000,
      str(len(mapped_lines)))
check("real dataset reducer emits 11 sources", len(reduced_lines) == 11,
      str(len(reduced_lines)))
counts = [int(line.split("\t")[1]) for line in reduced_lines]
totals = [int(line.split("\t")[2]) for line in reduced_lines]
check("real dataset puzzle counts sum to 1000", sum(counts) == 1000,
      str(sum(counts)))
check("real dataset instruction totals sum to 128491",
      sum(totals) == 128491, str(sum(totals)))
check("top source line exact",
      "goodpjw2008 (DAG-LNS)\t562\t85889\t152.83" in reduced_lines)

# 5. KNOWN BUG: mapper on a split without header (Hadoop cuts the file,
#    only the first piece has the header). Original DictReader mapper
#    returns 0 lines here. Expected failure, reported, not hidden.
no_header = "scored_0500,100,alpha\nscored_0501,50,beta\n"
out = run_script(MAPPER, no_header).stdout
if out == "":
    print("KNOWN BUG mapper without header returns 0 lines "
          "(DictReader eats first line as header, split data lost)")
else:
    print("NOTE mapper without header now returns: " + repr(out))

# 6. Original Spark script, run in a temp copy so output/ stays clean,
#    compared with MapReduce after normalizing header and avg format.
with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    (work / "Santa-2026").mkdir()
    (work / "pyspark_part").mkdir()
    shutil.copy(DATASET, work / "Santa-2026" / "sources.csv")
    shutil.copy(SPARK_SCRIPT, work / "pyspark_part" / "spark_analysis.py")
    result = subprocess.run(
        [sys.executable, str(work / "pyspark_part" / "spark_analysis.py")],
        capture_output=True, text=True,
    )
    check("spark script exits 0", result.returncode == 0,
          result.stderr[-500:])
    parts = list((work / "outputs" / "output_spark").glob("part-*.csv"))
    check("spark writes one part file", len(parts) == 1, str(parts))
    if parts:
        spark_lines = parts[0].read_text(encoding="utf-8").strip().split("\n")
        header, spark_rows = spark_lines[0], spark_lines[1:]
        check("spark output has header line",
              header == "source\tpuzzle_count\ttotal_instructions\tavg_instructions",
              header)

        def normalize(rows):
            normalized = []
            for row in rows:
                source, count, total, avg = row.split("\t")
                normalized.append(
                    source + "\t" + count + "\t" + total + "\t"
                    + format(float(avg), ".2f"))
            return sorted(normalized)

        check("spark output matches mapreduce after normalization",
              normalize(spark_rows) == normalize(reduced_lines))

print()
if failures:
    print("RESULT: FAIL (" + ", ".join(failures) + ")")
    sys.exit(1)
print("RESULT: ALL TESTS PASS (1 known bug reported above)")
