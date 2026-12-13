#!/usr/bin/env python3
"""Summarise surefire XML reports for the seal-build workflow.

Prints one line per module (run/passed/failed/errors/skipped), every failing
test, every skipped test grouped by reason (resolving @Ignore / assume reasons
from the test source when surefire records no message), and a TOTAL line last.
Exits non-zero when a test failed or errored, or when no test ran at all.
"""
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict


def source_for(module, classname):
    rel = classname.split("$")[0].replace(".", "/") + ".java"
    path = os.path.join(module, "src", "test", "java", rel)
    return path if os.path.exists(path) else None


def reason_from_source(module, classname, method):
    path = source_for(module, classname)
    if not path:
        return "no message recorded by surefire"
    with open(path, encoding="utf-8", errors="replace") as fh:
        lines = fh.read().splitlines()
    # Parameterised runs report "testFoo[1]"; the source declares "testFoo".
    method = re.sub(r"\[.*\]$", "", method)
    # Method-level @Ignore (look in the few lines above the method declaration).
    for idx, line in enumerate(lines):
        if re.search(r"\b(void|public)\s+%s\s*\(" % re.escape(method), line):
            window = lines[max(0, idx - 6):idx]
            for wline in window:
                m = re.search(r"@Ignore(\(.*\))?", wline)
                if m:
                    comment = " ".join(
                        w.strip() for w in window if w.strip().startswith("//")
                    )
                    return ("@Ignore%s %s" % (m.group(1) or "", comment)).strip()
            body = lines[idx:idx + 15]
            for bline in body:
                if re.search(r"assume\w*\(", bline):
                    return ("JUnit assumption not met for this parameterisation"
                            " (test does not apply to it): " + bline.strip())
            break
    for line in lines:
        m = re.search(r"^\s*@Ignore(\(.*\))?", line)
        if m:
            return "class-level @Ignore%s" % (m.group(1) or "")
    return "skipped by the runner without a message (inherited or parameterised skip)"


def print_failed_output(failures, max_classes=3, max_lines=40):
    """Print the WARN/ERROR tail of the redirected output of failing classes.

    Surefire redirects test output to <class>-output.txt, so the broker-side
    reason for a failure is otherwise absent from the job log.
    """
    classes = []
    for f in failures:
        cls = f.split(" ")[0].rsplit(".", 1)[0]
        if cls not in classes:
            classes.append(cls)
    for cls in classes[:max_classes]:
        for path in glob.glob("**/target/surefire-reports/%s-output.txt" % cls, recursive=True):
            with open(path, encoding="utf-8", errors="replace") as fh:
                lines = [l.rstrip() for l in fh
                         if re.search(r"WARN|ERROR|Exception", l)
                         and l.strip() != "java.lang.InterruptedException"]
            if len(lines) > max_lines:
                lines = lines[:max_lines - 15] + ["..."] + lines[-15:]
            print("---- %s (WARN/ERROR lines of test output)" % cls)
            for line in lines:
                print("  " + line[:300])


def main():
    totals = defaultdict(int)
    failures = []
    skips = defaultdict(list)
    per_module = {}
    for report in sorted(glob.glob("**/target/surefire-reports/TEST-*.xml", recursive=True)):
        module = report.split("/target/")[0]
        try:
            root = ET.parse(report).getroot()
        except ET.ParseError as exc:
            print("WARN: unparsable report %s: %s" % (report, exc))
            continue
        stats = per_module.setdefault(module, defaultdict(int))
        for case in root.iter("testcase"):
            cls = case.get("classname") or root.get("name")
            name = case.get("name")
            stats["run"] += 1
            if case.find("failure") is not None:
                stats["failed"] += 1
                failures.append("%s.%s" % (cls, name))
            elif case.find("error") is not None:
                stats["errors"] += 1
                failures.append("%s.%s (error)" % (cls, name))
            elif case.find("skipped") is not None:
                stats["skipped"] += 1
                msg = (case.find("skipped").get("message") or "").strip()
                if not msg:
                    msg = reason_from_source(module, cls, name)
                skips[msg].append("%s.%s" % (cls, name))
            else:
                stats["passed"] += 1
    print_failed_output(failures)
    print("=" * 72)
    print("SUREFIRE SUMMARY")
    for module, stats in sorted(per_module.items()):
        print("  %-32s run=%d passed=%d failed=%d errors=%d skipped=%d" % (
            module, stats["run"], stats["passed"], stats["failed"],
            stats["errors"], stats["skipped"]))
        for key, val in stats.items():
            totals[key] += val
    if failures:
        print("FAILED TESTS:")
        for f in failures:
            print("  " + f)
    if skips:
        print("SKIPPED TESTS (by reason):")
        for reason, tests in sorted(skips.items()):
            print("  [%d] %s: %s" % (len(tests), reason, ", ".join(sorted(tests))))
    if os.environ.get("EXCLUDED_TESTS"):
        print("EXCLUDED TESTS (not run, by the workflow's -Dtest selector):")
        print("  [1] " + os.environ["EXCLUDED_TESTS"])
    print("TOTAL: tests run=%d, passed=%d, failed=%d, errors=%d, skipped=%d" % (
        totals["run"], totals["passed"], totals["failed"], totals["errors"],
        totals["skipped"]))
    if totals["run"] == 0:
        if os.environ.get("TEST_FILTER"):
            # A scoped (test-filter) run selects tests in one leg only; the
            # other legs legitimately run none.
            print("No test in this leg matches the test filter %r" % os.environ["TEST_FILTER"])
            return 0
        print("ERROR: no test reports found")
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
