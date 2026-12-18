"""Keep only events from the synthetic lexical fixture and safe failure counts."""
import json
import re
import sys
from pathlib import Path

TARGET = "TestClusteredNewDomainLexicalIndexWithoutRebuild"


def export(source: Path, output: Path, case: str, exit_code: int) -> dict:
    if not re.fullmatch(r"app-package|focused-\d{2}", case):
        raise ValueError(f"invalid diagnostic case: {case}")
    summary = {"case": case, "exit_code": exit_code, "target_passes": 0,
               "target_failures": 0, "other_test_failures": 0,
               "incomplete_events": 0, "matching_refusal": False}
    in_handoff = False
    with source.open() as original, (output / f"{case}.lexical.jsonl").open("x") as retained:
        for line in original:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                summary["incomplete_events"] += 1
                continue
            action = event.get("Action")
            test = event.get("Test", "")
            if test != TARGET:
                if test and action == "fail":
                    summary["other_test_failures"] += 1
                continue
            message = event.get("Output", "")
            if action == "run":
                in_handoff = False
            elif action == "pass":
                summary["target_passes"] += 1
            elif action == "fail":
                summary["target_failures"] += 1
            if "lexical search after promotion:" in message:
                in_handoff = True
            if in_handoff and 'Search("quasar") did not return node' in message and "reasons=missing_manifest" in message:
                summary["matching_refusal"] = True
            if action != "output" or keep_output(message):
                retained.write(line)
    with (output / f"{case}.summary.json").open("x") as result:
        json.dump(summary, result, sort_keys=True)
        result.write("\n")
    return summary


def keep_output(message: str) -> bool:
    line = message.lstrip()
    return line.startswith(("raft20", "--- FAIL:", "--- PASS:", "lexical_raft_test.go:",
                            "cluster_leader_test.go:")) or (
        line.startswith("{") and ('"msg":"lexical handoff:' in line or
                                   '"msg":"async lexical durable replay' in line or
                                   '"msg":"enumerate lexical scopes' in line)
    )


if __name__ == "__main__":
    source, out, name, code = sys.argv[1:]
    print(json.dumps(export(Path(source), Path(out), name, int(code)), sort_keys=True))
