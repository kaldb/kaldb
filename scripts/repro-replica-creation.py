#!/usr/bin/env python3
"""Reproduce replica-creation races or check their fixes against the current checkout.

Requires Python 3.9+, Maven, and the JDK specified by astra/pom.xml (currently 25).
Set JAVA_HOME to that JDK. No Docker, ZooKeeper server, or cluster is required.

Examples (from any directory):
  python3 scripts/repro-replica-creation.py all --expect-bugs
  python3 scripts/repro-replica-creation.py duplicates
  python3 scripts/repro-replica-creation.py shutdown-cancellation

Default mode exits 1 while the selected bug exists, 0 when its contract passes.
--expect-bugs reverses that expectation to confirm the known baseline. Setup or
compilation failures exit 2, never a successful reproduction. --skip-build reuses
the Maven output; do not use it after editing production code or dependencies.
Build output and compiled probes stay in the checkout's ignored .superpowers/.
The probes model delayed cache visibility and callback delivery with mocks and
bounded latches. They do not establish production frequency or exhaustively
prove correctness. Fix PRs should promote their contracts into existing tests,
including real-store coverage for idempotency and cleanup. Reflection is used
only to reach private scheduling state; adapt the probes if that state changes.
"""

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


def main():
    """Build fresh production classes, compile the probes, and return their status."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "scenario", nargs="?", default="all",
        choices=("all", "duplicates", "shutdown-cancellation", "debounce", "late-callback"),
    )
    parser.add_argument("--expect-bugs", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    scratch = root / ".superpowers/repro-replica-creation"
    scratch.mkdir(parents=True, exist_ok=True)
    target = re.search(r"<javac.target>(\d+)</javac.target>", (root / "astra/pom.xml").read_text())
    if not target:
        raise RuntimeError("Cannot read javac.target from astra/pom.xml")
    release = target.group(1)
    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin/java") if java_home else shutil.which("java")
    javac = str(Path(java_home) / "bin/javac") if java_home else shutil.which("javac")
    if not java or not javac:
        raise RuntimeError("Set JAVA_HOME to a complete JDK " + release)
    for binary in (java, javac):
        version = subprocess.run([binary, "-version"], check=True, capture_output=True, text=True)
        if not re.search(r'\b(?:javac |version ")' + release + r'[.\s"]', version.stdout + version.stderr):
            raise RuntimeError("Set JAVA_HOME to JDK " + release + "; found " + (version.stdout + version.stderr).splitlines()[0])
    classpath_file = scratch / "classpath.txt"
    build_log = scratch / "build.log"
    if not args.skip_build:
        print("Building checkout; Maven output: " + str(build_log), flush=True)
        with build_log.open("w") as output:
            result = subprocess.run(
                ["mvn", "-B", "-ntp", "-f", str(root / "astra/pom.xml"), "-DskipTests",
                 "compile", "dependency:build-classpath", "-Dmdep.includeScope=test",
                 "-Dmdep.outputFile=" + str(classpath_file)],
                cwd=root, stdout=output, stderr=subprocess.STDOUT,
            )
        if result.returncode:
            print("\n".join(build_log.read_text().splitlines()[-35:]), file=sys.stderr)
            raise RuntimeError("Maven setup failed; see " + str(build_log))
    if not classpath_file.exists():
        raise RuntimeError("No dependency classpath; rerun without --skip-build")
    dependencies = classpath_file.read_text().strip().split(os.pathsep)
    mockito = next((p for p in dependencies if Path(p).name.startswith("mockito-core-")), None)
    if mockito is None:
        raise RuntimeError("Mockito agent missing from dependency classpath")
    classes = scratch / "classes"
    classes.mkdir(exist_ok=True)
    classpath = os.pathsep.join([str(root / "astra/target/classes"), *dependencies])
    subprocess.run(
        [javac, "--enable-preview", "--release", release, "-cp", classpath, "-d", str(classes),
         str(root / "scripts/repro/ReplicaCreationRaceRepro.java")],
        cwd=root, check=True,
    )
    command = [java, "--enable-preview", "-javaagent:" + mockito,
               "-cp", os.pathsep.join([str(classes), classpath]),
               "com.slack.astra.clusterManager.ReplicaCreationRaceRepro", args.scenario]
    if args.expect_bugs:
        command.append("--expect-bugs")
    result = subprocess.run(command, cwd=root)
    return result.returncode if result.returncode in (0, 1) else 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        print("SETUP ERROR: " + str(error), file=sys.stderr)
        sys.exit(2)
