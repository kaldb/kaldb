#!/usr/bin/env python3
"""Run reproducible OTLP JMH comparisons or summarize a JFR CPU/allocation profile."""

import argparse
from collections import Counter
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess


def summarize(java, recording):
    """Summarize sampled stacks; allocation weights are estimates, not exact byte counts."""
    result = subprocess.run(
        [str(java.with_name("jfr")), "print", "--json", "--stack-depth", "64",
         "--events", "jdk.ExecutionSample,jdk.ObjectAllocationSample", str(recording)],
        check=True, capture_output=True, text=True,
    )
    cpu, inclusive, allocations = Counter(), Counter(), Counter()
    events = json.loads(result.stdout)["recording"]["events"]
    # The first allocation sample can carry weight from before recording began.
    # Exclude the first second and non-workload threads from the sampled summary.
    cutoff = min(datetime.fromisoformat(e["values"]["startTime"]) for e in events) + timedelta(seconds=1)
    for event in events:
        value = event["values"]
        if datetime.fromisoformat(value["startTime"]) < cutoff:
            continue
        thread = value.get("sampledThread") or value.get("eventThread") or {}
        name = thread.get("javaName", "")
        if name != "main" and "jmh-worker" not in name:
            continue
        frames = (value.get("stackTrace") or {}).get("frames", [])
        names = [f["method"]["type"]["name"].replace("/", ".") + "." + f["method"]["name"]
                 for f in frames]
        if event["type"] == "jdk.ExecutionSample":
            if names:
                cpu[names[0]] += 1
            inclusive.update(set(n for n in names if n.startswith("com.slack.astra.")))
        else:
            caller = next((n for n in names if n.startswith("com.slack.astra.")), "other")
            allocations[caller] += value["weight"]
    print(json.dumps({"cpu_samples": sum(cpu.values()), "cpu_leaf": cpu.most_common(20),
                      "cpu_project_inclusive": inclusive.most_common(20),
                      "sampled_allocated_bytes_by_project_caller": allocations.most_common(20)}, indent=2))


def main():
    """Record revision/environment metadata and delegate measurement to JMH 1.37."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label", default="run", help="Unique output label (existing results are protected)")
    parser.add_argument("--profile", action="store_true", help="Add JFR; run separately from comparison timing")
    parser.add_argument("--summarize-jfr", type=Path)
    parser.add_argument("jmh_args", nargs=argparse.REMAINDER, help="JMH options after --")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    java = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.environ.get("JAVA_HOME") else Path(shutil.which("java") or "java")
    if args.summarize_jfr:
        summarize(java, args.summarize_jfr)
        return
    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.label):
        parser.error("label must contain only letters, digits, underscores and hyphens")
    jar = root / "benchmarks/target/benchmarks.jar"
    if not jar.exists():
        parser.error("build first: mvn -pl benchmarks -am package -DskipTests")
    output = root / "benchmarks/jmh-output/otel-ingest" / args.label
    output.mkdir(parents=True, exist_ok=False)
    extra = args.jmh_args[1:] if args.jmh_args[:1] == ["--"] else args.jmh_args
    command = [str(java), "--enable-preview", "-Dlog4j.configurationFile=" + str(root / "benchmarks/log4j2.xml"),
               "-jar", str(jar), "OtlpIngestBenchmark",
               "-prof", "gc", "-foe", "true", "-rf", "json", "-rff", str(output / "results.json")]
    if args.profile:
        command += ["-prof", "jfr:dir=" + str(output / "profiles")]
    command += extra
    with jar.open("rb") as jar_file:
        jar_digest = hashlib.file_digest(jar_file, "sha256").hexdigest()
    metadata = {
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
        "git_status": subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True),
        "java": subprocess.run([str(java), "-version"], capture_output=True, text=True, check=True).stderr,
        "platform": platform.platform(), "logical_cpus": os.cpu_count(), "command": command,
        "benchmark_jar_sha256": jar_digest,
        "started_at": datetime.now().astimezone().isoformat(),
    }
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    with (output / "console.log").open("w") as log:
        result = subprocess.run(command, cwd=root, stdout=log, stderr=subprocess.STDOUT)
    print(f"JMH exit={result.returncode}; results and log: {output}", flush=True)
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
