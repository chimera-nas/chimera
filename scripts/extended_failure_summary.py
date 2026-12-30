#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense
"""Summarise the failing tests of an Extended run, grouped by test.

Usage: extended_failure_summary.py <results-dir> [--known FILE] [--repo OWNER/NAME]
                                   [--failed-jobs FILE]

<results-dir> holds one subdirectory per test job (the downloaded `ctest-*`
artifacts), each with the CTest JUnit file(s) of that job.  The Extended run has
about a hundred jobs, so the per-job table that ci_test_report.py prints for a
pull request is too long to read there.  This report turns it around: one row
per failing test, saying in how many of the jobs that ran it the test failed.

  * a test that fails in every job that ran it is deterministic;
  * a test that fails in some of them is intermittent;
  * a test that failed once is a one-off.

--known names a file of "<regex> <reference>" lines.  A failing test whose name
matches a regex is shown with its reference (#1234, owner/repo#1234 or a URL);
a failing test that matches none is marked untracked and listed first, since
that is the one that needs a person to look.

--failed-jobs names a file with one failed job name per line (the Actions API
knows jobs that failed before running any test, which have no JUnit file).

The Markdown goes to stdout, for $GITHUB_STEP_SUMMARY.
"""
import argparse
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET

BAR_CELLS = 10
MAX_TESTS = 60
MAX_JOBS_LISTED = 40
MAX_MESSAGE = 160


def job_label(dirname):
    """Return a readable job name from an artifact directory name."""
    base = os.path.basename(dirname.rstrip("/"))
    for prefix in ("ctest-junit-", "ctest-"):
        if base.startswith(prefix):
            return base[len(prefix):]
    return base


def read_junit(path):
    """Yield (test name, outcome, message) for each testcase of a JUnit file.

    The outcome is "fail", "pass" or "skip".  The files carry the output of every
    test, so they are read as a stream and each element is released at once.
    """
    try:
        for _, element in ET.iterparse(path, events=("end",)):
            if element.tag != "testcase":
                continue
            name = element.get("name") or "?"
            status = element.get("status")
            failure = element.find("failure")
            if failure is None:
                failure = element.find("error")
            if failure is not None or status == "fail":
                message = ""
                if failure is not None:
                    message = (failure.get("message") or "").strip()
                yield name, "fail", message
            elif element.find("skipped") is not None or status in ("notrun", "disabled"):
                yield name, "skip", ""
            else:
                yield name, "pass", ""
            element.clear()
    except (ET.ParseError, OSError) as error:
        print(f"warning: cannot read {path}: {error}", file=sys.stderr)


def collect(results_dir):
    """Return (jobs, tests): the job labels and, per test, where it ran and failed."""
    jobs = []
    tests = {}
    for directory in sorted(glob.glob(os.path.join(results_dir, "*"))):
        if not os.path.isdir(directory):
            continue
        label = job_label(directory)
        files = sorted(glob.glob(os.path.join(directory, "*.xml")))
        if not files:
            continue
        jobs.append(label)
        for path in files:
            for name, outcome, message in read_junit(path):
                if outcome == "skip":
                    continue
                entry = tests.setdefault(name, {"ran": set(), "failed": {}})
                entry["ran"].add(label)
                if outcome == "fail":
                    entry["failed"][label] = message
    return jobs, tests


def load_known(path):
    """Return a list of (compiled regex, reference) from the known-failures file."""
    known = []
    if not path or not os.path.exists(path):
        return known
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if line.lstrip().startswith("#"):
                continue
            fields = line.split(None, 1)
            if len(fields) != 2:
                continue
            try:
                known.append((re.compile(fields[0]), fields[1].strip()))
            except re.error as error:
                print(f"warning: bad regex {fields[0]!r}: {error}", file=sys.stderr)
    return known


def reference_link(reference, repo):
    """Render a reference as a Markdown link where it names an issue."""
    if reference.startswith(("http://", "https://")):
        return reference
    match = re.fullmatch(r"([\w.-]+/[\w.-]+)#(\d+)", reference)
    if match:
        return f"[{reference}](https://github.com/{match.group(1)}/issues/{match.group(2)})"
    match = re.fullmatch(r"#(\d+)", reference)
    if match and repo:
        return f"[{reference}](https://github.com/{repo}/issues/{match.group(1)})"
    return reference


def known_entry(name, known):
    """Return (regex text, reference) of the first known-failure line matching the test."""
    for pattern, reference in known:
        if pattern.search(name):
            return pattern.pattern, reference
    return None


def pattern_of(failed, ran):
    """Return (icon, word) for how often a test failed among the jobs that ran it."""
    if failed == ran and ran > 1:
        return "🔴", "every job"
    if failed == 1:
        return "⚪", "one job"
    return "🟡", "some jobs"


def bar(failed, ran):
    """Return a fixed-width bar of the failing share."""
    filled = max(1, round(BAR_CELLS * failed / ran)) if failed else 0
    return "█" * filled + "░" * (BAR_CELLS - filled)


def cell(text):
    """Escape a table cell."""
    return text.replace("|", "\\|").replace("\n", " ")


def group_failures(tests, known):
    """Group the failing tests: untracked ones singly, known ones per known-failure line.

    A known line such as the DELEG21 one matches a test per backend; showing six
    rows for one issue would bury the untracked failures, so those are folded
    into one row.  Returns a list of dicts with the keys label, reference, tests,
    ran (job labels) and failed (job label -> message).
    """
    groups = {}
    for name, entry in tests.items():
        if not entry["failed"]:
            continue
        match = known_entry(name, known)
        key = match[0] if match else name
        group = groups.setdefault(key, {
            "label": key if match else name,
            "reference": match[1] if match else None,
            "tests": [], "ran": set(), "failed": {},
        })
        group["tests"].append(name)
        group["ran"] |= entry["ran"]
        for label, message in entry["failed"].items():
            group["failed"].setdefault(label, message)
    ordered = list(groups.values())
    ordered.sort(key=lambda g: (g["reference"] is not None, -len(g["failed"]), g["label"]))
    return ordered


def render(jobs, tests, known, repo, failed_jobs):
    """Return the report as a list of Markdown lines."""
    groups = group_failures(tests, known)
    untracked = sum(1 for g in groups if g["reference"] is None)
    failing_tests = sum(len(g["tests"]) for g in groups)
    jobs_with_failures = {label for g in groups for label in g["failed"]}

    out = ["## Extended failures by test", ""]
    if not groups:
        out.append(f"✅ No failing test in {len(jobs)} job(s) that reported results.")
        out.append("")
        return out + failed_jobs_section(failed_jobs)
    out.append(
        f"❌ **{failing_tests} failing test(s)** in {len(jobs_with_failures)} of {len(jobs)} "
        f"job(s) that reported results; **{untracked} untracked**."
    )
    out.append("")
    out.append("| | Test | Failed in | Jobs that ran it | Issue |")
    out.append("|---|---|---|--:|---|")
    for group in groups[:MAX_TESTS]:
        failed, ran = len(group["failed"]), len(group["ran"])
        icon, word = pattern_of(failed, ran)
        count = len(group["tests"])
        name = f"`{cell(group['label'])}`" + (f" ({count} tests)" if count > 1 else "")
        issue = "**untracked**" if group["reference"] is None else reference_link(group["reference"], repo)
        out.append(f"| {icon} | {name} | `{bar(failed, ran)}` {failed} ({word}) | {ran} | {issue} |")
    if len(groups) > MAX_TESTS:
        out.append(f"| | _{len(groups) - MAX_TESTS} more not shown_ | | | |")
    out.append("")
    out.append("🔴 failed in every job that ran it · 🟡 in some of them · ⚪ in one only. "
               "The count is of jobs in this run, so a 🟡 or ⚪ test may be a flake.")
    out.append("")

    out.append("### Where each test failed")
    out.append("")
    for group in groups[:MAX_TESTS]:
        labels = sorted(group["failed"])
        messages = sorted({m for m in group["failed"].values() if m})
        out.append(f"<details><summary><code>{group['label']}</code> — {len(labels)} job(s)</summary>")
        out.append("")
        if len(group["tests"]) > 1:
            out.append("Tests: " + ", ".join(f"`{t}`" for t in sorted(group["tests"])[:MAX_JOBS_LISTED]))
            out.append("")
        for label in labels[:MAX_JOBS_LISTED]:
            out.append(f"- {label}")
        if len(labels) > MAX_JOBS_LISTED:
            out.append(f"- _{len(labels) - MAX_JOBS_LISTED} more_")
        if messages:
            out.append("")
            out.append("Reported as: " + "; ".join(f"`{m[:MAX_MESSAGE]}`" for m in messages[:3]))
        out.append("")
        out.append("</details>")
        out.append("")
    return out + failed_jobs_section(failed_jobs)


def failed_jobs_section(failed_jobs):
    """Return the lines listing the jobs the Actions API reports as failed."""
    if not failed_jobs:
        return []
    out = [f"<details><summary>{len(failed_jobs)} job(s) failed in this run</summary>", ""]
    out.extend(f"- {name}" for name in failed_jobs[:MAX_JOBS_LISTED * 2])
    out.append("")
    out.append("</details>")
    out.append("")
    return out


def main():
    """Print the report for the artifacts in the given directory."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("results_dir")
    parser.add_argument("--known", help="file of '<regex> <reference>' lines")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""),
                        help="OWNER/NAME, to turn #1234 references into links")
    parser.add_argument("--failed-jobs", help="file with one failed job name per line")
    args = parser.parse_args()

    jobs, tests = collect(args.results_dir)
    failed_jobs = []
    if args.failed_jobs and os.path.exists(args.failed_jobs):
        with open(args.failed_jobs, encoding="utf-8") as handle:
            failed_jobs = sorted({line.strip() for line in handle if line.strip()})
    if not jobs:
        print("## Extended failures by test\n\n_No test-result artifacts found._")
        return
    print("\n".join(render(jobs, tests, load_known(args.known), args.repo, failed_jobs)))


if __name__ == "__main__":
    main()
