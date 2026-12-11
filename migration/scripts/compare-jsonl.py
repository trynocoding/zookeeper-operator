"""Replay JSONL requests against two oracles and their recorded Go results."""

import json
import subprocess
import sys
from contextlib import nullcontext
from dataclasses import dataclass


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON field {key!r}")
        obj[key] = value
    return obj


@dataclass(frozen=True)
class Number:
    token: str


def unexpected_number(token):
    raise ValueError(f"expected a JSON number, got {token!r}")


def read_row(line, field, number):
    try:
        row = json.loads(
            line,
            object_pairs_hook=unique_object,
            parse_int=Number,
            parse_float=Number,
            parse_constant=unexpected_number,
        )
        keys = {"id", field, "want"} if field == "input" else {"id", field}
        if not isinstance(row, dict) or row.keys() != keys:
            raise ValueError(f"expected fields {', '.join(sorted(keys))}")
        if not isinstance(row["id"], str) or not row["id"]:
            raise ValueError("expected a nonempty string id")
        if any(not isinstance(row[key], dict) for key in keys - {"id"}):
            raise ValueError("expected object values for fields other than id")
        return row
    except ValueError as error:
        raise ValueError(f"line {number}: {error}") from error


def run_oracle(name, command, requests, expected_ids):
    proc = subprocess.run(command, input=requests, stdout=subprocess.PIPE, timeout=60)
    results = {}
    failures = int(proc.returncode != 0)
    if failures:
        print(f"{name}: exited with status {proc.returncode}", file=sys.stderr)
    for number, line in enumerate(proc.stdout.splitlines(), 1):
        try:
            row = read_row(line, "result", number)
            case_id = row["id"]
            if case_id not in expected_ids or case_id in results:
                raise ValueError(f"line {number}: unexpected or duplicate id {case_id!r}")
            results[case_id] = row["result"]
        except ValueError as error:
            failures += 1
            print(f"{name}: {error}", file=sys.stderr)
    return results, failures


def canonical(obj):
    if isinstance(obj, dict):
        return "{" + ",".join(json.dumps(key) + ":" + canonical(obj[key]) for key in sorted(obj)) + "}"
    if isinstance(obj, list):
        return "[" + ",".join(map(canonical, obj)) + "]"
    if isinstance(obj, Number):
        return obj.token
    return json.dumps(obj)


def compare(path, go_oracle, rust_oracle):
    requests = []
    expected = {}
    with nullcontext(sys.stdin.buffer) if path == "-" else open(path, "rb") as source:
        for number, line in enumerate(source, 1):
            row = read_row(line, "input", number)
            case_id = row["id"]
            if case_id in expected:
                raise ValueError(f"line {number}: duplicate fixture id {case_id!r}")
            expected[case_id] = row["want"]
            requests.append(canonical({"id": case_id, "input": row["input"]}))
    if not expected:
        raise ValueError("empty fixture")
    payload = ("\n".join(requests) + "\n").encode()
    go, go_failures = run_oracle("Go", [go_oracle, "run"], payload, expected)
    rust, rust_failures = run_oracle("Rust", [rust_oracle], payload, expected)

    compared = differences = 0
    for case_id, want in expected.items():
        if case_id not in go or case_id not in rust:
            print(f"case {case_id!r}: missing result (Go={case_id in go}, Rust={case_id in rust})", file=sys.stderr)
            continue
        compared += 1
        recorded, go_result, rust_result = map(canonical, (want, go[case_id], rust[case_id]))
        if recorded != go_result or go_result != rust_result:
            differences += 1
            print(f"case {case_id!r}: difference\n  recorded {recorded}\n  Go       {go_result}\n  Rust     {rust_result}", file=sys.stderr)
    skipped = len(expected) - compared
    failures = go_failures + rust_failures
    print(f"planned={len(expected)} go_executed={len(go)} rust_executed={len(rust)} "
          f"compared={compared} skipped={skipped} differences={differences} process_errors={failures}")
    return 1 if skipped or differences or failures else 0


if __name__ == "__main__":
    try:
        sys.exit(compare(*sys.argv[1:]))
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        sys.exit(f"JSONL comparison: {error}")
