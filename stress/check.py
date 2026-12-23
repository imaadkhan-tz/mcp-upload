"""Fail on any broken invariant in the stress harness's results.

Reads the JSON that ``run.py`` writes and, optionally, what ``fuzz.py``,
``sep_flow.py`` and ``files_flow.py`` print, and exits 1 with one line per violation.
Only invariants that hold on any machine are checked: bytes, counts of winners,
refusals and leftovers. Throughput, latency and memory figures vary with the runner
and are never compared.

    python stress/check.py results.json [--require name,...]
    python stress/check.py --fuzz fuzz.txt --sep-flow sep_flow.json --files-flow files_flow.json

A scenario, or a part of one, that reports ``{"supported": false}`` is skipped, unless
it is named in ``--require``: a required scenario must be present and supported.
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

# Anywhere in a scenario's result, these keys must hold these values.
MUST_BE_ZERO = (
    "integrity_violations",
    "solo_integrity_violations",
    "race_integrity_violations",
    "committed_despite_mismatch",
    "match_completed_but_bytes_wrong",
    "completed_but_wrong_or_missing_bytes",
    "failed_but_committed",
    "failed_but_file_present",
    "temp_files_left",
    "bob_status_leaks",
    "bob_claim_wins",
    "refused_but_committed",
    "owner_after_refusal_wrong_bytes",
    "landed_elsewhere_or_wrong_bytes",
    "commits_to_destinations_not_offered",
    "anonymous_status_leaks",
    "anonymous_claim_wins",
    "stored_but_not_recorded",
    "sole_uploader_refused",
    "sole_claimer_refused",
    "second_claim_wins",
    "refused_after_they_expired",
    "still_redeemed_after_shutdown",
)
MUST_BE_TRUE = (
    "integrity_ok",
    "gateway_alive_after",
    "hook_counts_exact",
    "matches_sha256_of_bytes_sent",
)
MUST_BE_FALSE = ("gateway_killed_for_memory",)
MUST_BE_EMPTY = ("invariant_violations",)

Problems = list[str]


def unsupported(node: Any) -> bool:
    return isinstance(node, dict) and node.get("supported") is False


def walk(node: Any, path: str) -> Iterator[tuple[str, dict[str, Any]]]:
    """Every dict under ``node`` with its dotted path, skipping unsupported parts."""
    if unsupported(node):
        return
    if isinstance(node, dict):
        yield path, node
        for key, value in node.items():
            yield from walk(value, f"{path}.{key}")
    elif isinstance(node, list):
        for i, value in enumerate(node):
            yield from walk(value, f"{path}[{i}]")


def check_generic(name: str, result: dict[str, Any], out: Problems) -> None:
    for path, node in walk(result, name):
        if "harness_error" in node:
            out.append(f"{path}: harness_error {node['harness_error']}")
        for key in MUST_BE_ZERO:
            if key in node and node[key] != 0:
                out.append(f"{path}.{key} = {node[key]!r}, expected 0")
        for key in MUST_BE_TRUE:
            if key in node and node[key] is not True:
                out.append(f"{path}.{key} = {node[key]!r}, expected true")
        for key in MUST_BE_FALSE:
            if key in node and node[key] is not False:
                out.append(f"{path}.{key} = {node[key]!r}, expected false")
        for key in MUST_BE_EMPTY:
            if key in node and node[key]:
                out.append(f"{path}.{key} = {node[key]!r}, expected empty")


def never_completed(path: str, outcomes: Any, out: Problems) -> None:
    if not isinstance(outcomes, dict):
        out.append(f"{path} missing")
    elif outcomes.get("completed"):
        out.append(f"{path}: {outcomes['completed']} completed, expected none")


def one_winner_each(path: str, by_count: Any, out: Problems) -> None:
    """``by_count`` maps a number of winners to how many records or tickets had it."""
    if not isinstance(by_count, dict) or not by_count:
        out.append(f"{path} missing or empty")
    elif set(by_count) != {"1"}:
        out.append(f"{path} = {by_count!r}, expected exactly one winner each")


def header_bomb(r: dict[str, Any], out: Problems) -> None:
    if r.get("outcome") == "completed":
        out.append("header_bomb.outcome = 'completed', expected a refusal")


def header_bomb_under_load(r: dict[str, Any], out: Problems) -> None:
    never_completed("header_bomb_under_load.bomb_outcomes", r.get("bomb_outcomes"), out)


def epilogue_valid(r: dict[str, Any], out: Problems) -> None:
    outcomes = r.get("outcomes")
    if not isinstance(outcomes, dict) or set(outcomes) != {"completed"}:
        out.append(f"epilogue_valid.outcomes = {outcomes!r}, expected all completed")


def burst_over_cap(r: dict[str, Any], out: Problems) -> None:
    peak, cap = r.get("backend_peak_concurrency"), r.get("cap")
    if not isinstance(peak, int) or not isinstance(cap, int):
        out.append(f"burst_over_cap: peak {peak!r} or cap {cap!r} missing")
    elif peak > cap:
        out.append(f"burst_over_cap.backend_peak_concurrency = {peak}, over the cap of {cap}")


def policy_edges(r: dict[str, Any], out: Problems) -> None:
    widen = r.get("widen_accept_issue")
    if widen is None or widen == "issued":
        out.append(f"policy_edges.widen_accept_issue = {widen!r}, expected a refusal")
    ttl = r.get("ttl_zero")
    if ttl is None or str(ttl).startswith("issued"):
        out.append(f"policy_edges.ttl_zero = {ttl!r}, expected a refusal")
    if r.get("exe_into_image_destination") == "completed":
        out.append("policy_edges.exe_into_image_destination = 'completed'")


def chaos(r: dict[str, Any], out: Problems) -> None:
    kinds = r.get("outcomes_by_kind") or {}
    for kind in ("oversize", "garbage", "junk_header"):
        never_completed(f"chaos.outcomes_by_kind.{kind}", kinds.get(kind), out)


def digest_integrity(r: dict[str, Any], out: Problems) -> None:
    kinds = r.get("outcomes_by_kind") or {}
    for kind in ("wrong_digest", "size_over", "size_under"):
        never_completed(f"digest_integrity.outcomes_by_kind.{kind}", kinds.get(kind), out)


def claim_race(r: dict[str, Any], out: Problems) -> None:
    for store in ("memory", "sqlite"):
        part = r.get(store)
        if unsupported(part):
            continue
        if not isinstance(part, dict):
            out.append(f"claim_race.{store} missing")
            continue
        by_count = part.get("records_by_winner_count")
        one_winner_each(f"claim_race.{store}.records_by_winner_count", by_count, out)
        if isinstance(by_count, dict) and part.get("total_wins") != sum(by_count.values()):
            out.append(f"claim_race.{store}.total_wins = {part.get('total_wins')!r}")


def two_replicas(name: str) -> Callable[[dict[str, Any], Problems], None]:
    def check(r: dict[str, Any], out: Problems) -> None:
        for key in ("race_tickets_by_winner_count", "claim_records_by_winner_count"):
            one_winner_each(f"{name}.{key}", r.get(key), out)
        for key in ("status_on_a", "status_on_b"):
            wrong = (r.get(key) or {}).get("wrong")
            if wrong != 0:
                out.append(f"{name}.{key}.wrong = {wrong!r}, expected 0")

    return check


def error_details(r: dict[str, Any], out: Problems) -> None:
    for case, entry in r.items():
        if isinstance(entry, dict) and "http" in entry and 200 <= entry["http"] < 300:
            out.append(f"error_details.{case}.http = {entry['http']}, expected a refusal")


def digest_format(r: dict[str, Any], out: Problems) -> None:
    if r.get("outcome") != "completed":
        out.append(f"digest_format.outcome = {r.get('outcome')!r}, expected completed")
    if "matches_sha256_of_bytes_sent" not in r:
        out.append("digest_format.matches_sha256_of_bytes_sent missing")


def filename_hygiene(r: dict[str, Any], out: Problems) -> None:
    for case, entry in r.items():
        if not isinstance(entry, dict) or "outcome" not in entry:
            continue
        if entry.get("has_u202e") is not False:
            out.append(f"filename_hygiene.{case}.has_u202e = {entry.get('has_u202e')!r}")
        if entry.get("is_nfc") is not True:
            out.append(f"filename_hygiene.{case}.is_nfc = {entry.get('is_nfc')!r}")
        size = entry.get("utf8_bytes")
        if not isinstance(size, int) or size > 255:
            out.append(f"filename_hygiene.{case}.utf8_bytes = {size!r}, expected <= 255")


def sink_mixed_failures(r: dict[str, Any], out: Problems) -> None:
    kinds = r.get("outcomes_by_kind") or {}
    for kind in ("oversize", "wrong_digest", "vanish"):
        never_completed(f"sink_mixed_failures.outcomes_by_kind.{kind}", kinds.get(kind), out)


def raw_uploads(r: dict[str, Any], out: Problems) -> None:
    kinds: dict[str, Any] = r.get("outcomes_by_kind") or {}
    for kind, outcomes in kinds.items():
        if kind != "honest":
            never_completed(f"raw_uploads.outcomes_by_kind.{kind}", outcomes, out)
    completed = (kinds.get("honest") or {}).get("completed", 0)
    if r.get("honest_names_ok") != completed:
        out.append(
            f"raw_uploads.honest_names_ok = {r.get('honest_names_ok')!r}, "
            f"expected {completed} (every completed honest upload)"
        )


# What each kind of bad token must get. A connection reset (status 0) is tolerated, as
# for every early refusal in this harness: the gateway answered and closed while the
# client was still writing. The record check below proves the ticket was not spent.
_AUTH_HTTP = {"missing": "401", "invalid": "401", "other_owner": "403"}


def bearer_auth(r: dict[str, Any], out: Problems) -> None:
    for part in ("ticket_bearer", "bearer"):
        p = r.get(part)
        name = f"bearer_auth.{part}"
        if unsupported(p):
            continue
        if not isinstance(p, dict):
            out.append(f"{name} missing")
            continue
        if p.get("honest_outcomes") != {"completed": 100}:
            out.append(f"{name}.honest_outcomes = {p.get('honest_outcomes')!r}")
        kinds = p.get("refusal_outcomes_by_kind") or {}
        if set(kinds) != set(_AUTH_HTTP):
            out.append(f"{name}.refusal_outcomes_by_kind has {sorted(kinds)}")
        for kind, outcomes in kinds.items():
            never_completed(f"{name}.refusal_outcomes_by_kind.{kind}", outcomes, out)
        for kind, codes in (p.get("refusal_http_by_kind") or {}).items():
            if extra := set(codes) - {_AUTH_HTTP.get(kind), "0"}:
                out.append(f"{name}.refusal_http_by_kind.{kind} has {sorted(extra)}")
        for kind, after in (p.get("record_after_refusal_by_kind") or {}).items():
            if set(after) != {"issued"}:
                out.append(f"{name}.record_after_refusal_by_kind.{kind} = {after!r}")
        if p.get("owner_after_refusal_outcomes") != {"completed": 30}:
            out.append(
                f"{name}.owner_after_refusal_outcomes = {p.get('owner_after_refusal_outcomes')!r}"
            )
        one_winner_each(
            f"{name}.race_tickets_by_winner_count", p.get("race_tickets_by_winner_count"), out
        )
        if part == "bearer" and p.get("urls_with_a_secret") != 0:
            out.append(f"{name}.urls_with_a_secret = {p.get('urls_with_a_secret')!r}")
    for part in ("bearer_race_sqlite", "bearer_race_redis"):
        p = r.get(part)
        if unsupported(p) or (isinstance(p, dict) and "skipped" in p):
            continue
        if not isinstance(p, dict):
            out.append(f"bearer_auth.{part} missing")
            continue
        one_winner_each(
            f"bearer_auth.{part}.race_tickets_by_winner_count",
            p.get("race_tickets_by_winner_count"),
            out,
        )


def bearer_resource(r: dict[str, Any], out: Problems) -> None:
    for part in ("ticket_bearer", "bearer"):
        p = r.get(part)
        name = f"bearer_resource.{part}"
        if unsupported(p):
            continue
        if not isinstance(p, dict):
            out.append(f"{name} missing")
            continue
        n = p.get("flows_each")
        expected = {
            "honest_outcomes": {"completed": n},
            "wrong_resource_upload_outcome": {"wrongResource": n},
            "ticket_after_wrong_resource": {"issued": n},
            "owner_after_wrong_resource": {"completed": n},
            "mcp_endpoint_with_wrong_resource": {"401": n},
            # A valid token without a required scope: 403 insufficient_scope from both
            # routes (RFC 6750 section 3.1), before the ticket is spent.
            "missing_scope_upload": {"403 insufficient_scope": n},
            "missing_scope_upload_reason": {"insufficientScope": n},
            "missing_scope_upload_challenge": {"insufficient_scope": n},
            "ticket_after_missing_scope": {"issued": n},
            "owner_after_missing_scope": {"completed": n},
            "mcp_endpoint_with_missing_scope": {"403 insufficient_scope": n},
            "missing_scope_same_answer_as_mcp": n,
            "flow_errors": [],
        }
        for key, want in expected.items():
            if p.get(key) != want:
                out.append(f"{name}.{key} = {p.get(key)!r}")
        if set(p.get("wrong_resource_upload_http") or {"none": 1}) - {"401"}:
            out.append(
                f"{name}.wrong_resource_upload_http = {p.get('wrong_resource_upload_http')!r}"
            )
        if p.get("backend_commits") != 3 * n or p.get("expected_commits") != 3 * n:
            out.append(
                f"{name}: {p.get('backend_commits')!r} backend commits, "
                f"{p.get('expected_commits')!r} expected, {3 * n} flows"
            )
        if p.get("commits_matching_sent_sha256") != p.get("expected_commits"):
            out.append(
                f"{name}.commits_matching_sent_sha256 = {p.get('commits_matching_sent_sha256')!r}"
            )


def all_flows_passed(
    name: str, kinds: tuple[str, ...]
) -> Callable[[dict[str, Any], Problems], None]:
    def check(r: dict[str, Any], out: Problems) -> None:
        flows = r.get("flows") or {}
        for kind in kinds:
            entry = flows.get(kind)
            if not isinstance(entry, dict):
                out.append(f"{name}.flows.{kind} missing")
            elif entry.get("failed") != 0 or entry.get("passed") != entry.get("flows"):
                out.append(
                    f"{name}.flows.{kind}: {entry.get('passed')}/{entry.get('flows')} passed "
                    f"{entry.get('errors', [])}"
                )
        commits, expected = r.get("backend_commits"), r.get("expected_commits")
        if not isinstance(commits, int) or commits != expected:
            out.append(f"{name}: {commits!r} backend commits, {expected!r} expected")
        matching = r.get("commits_matching_sent_sha256", expected)
        if matching != expected:
            out.append(f"{name}: {matching!r} commits match the bytes sent, {expected!r} expected")

    return check


def only_outcome(
    name: str, key: str, want: dict[str, int] | int
) -> Callable[[dict[str, Any], Problems], None]:
    def check(r: dict[str, Any], out: Problems) -> None:
        if r.get(key) != want:
            out.append(f"{name}.{key} = {r.get(key)!r}, expected {want!r}")

    return check


def expired_tickets_fill_store(r: dict[str, Any], out: Problems) -> None:
    for store in ("memory", "sqlite"):
        part, name = r.get(store) or {}, f"expired_tickets_fill_store.{store}"
        only_outcome(name, "upload_outcomes", {"completed": 50})(part, out)
        if part.get("refused_while_the_tickets_were_live") != "StoreFull":
            out.append(f"{name}: the store was never full, so this proved nothing")


def greedy_user(r: dict[str, Any], out: Problems) -> None:
    for store in ("memory", "sqlite", "redis"):
        part, name = r.get(store) or {}, f"greedy_user.{store}"
        if store == "redis" and "skipped" in part:
            continue
        tickets, uploads = part.get("tickets") or {}, part.get("uploads") or {}
        only_outcome(name, "greedy_given", 10)(tickets, out)
        only_outcome(name, "others_given", 20)(tickets, out)
        only_outcome(name, "greedy", {"completed": 4, "too_many_for_owner": 6})(uploads, out)
        only_outcome(name, "others", {"completed": 20})(uploads, out)
        only_outcome(name, "greedy_refused_then_retried", {"completed": 6})(uploads, out)
        only_outcome(name, "greedy_asks_again", True)(uploads, out)


def redis_outage(r: dict[str, Any], out: Problems) -> None:
    only_outcome("redis_outage", "hook_counts", {"completed": 50})(r, out)
    if r.get("redeemed_before_outage") != 50 or not r.get("connections_refused"):
        out.append("redis_outage: Redis was not down as the uploads ended, so this proved nothing")


def redis_lost_replies(r: dict[str, Any], out: Problems) -> None:
    only_outcome("redis_lost_replies", "first_claims", {"claimed": 200})(r, out)
    if not r.get("replies_lost"):
        out.append("redis_lost_replies: no reply was lost, so this proved nothing")


def stuck_sink(r: dict[str, Any], out: Problems) -> None:
    only_outcome("stuck_sink", "stuck_outcomes", {"sink_failed": 4})(r, out)
    only_outcome("stuck_sink", "honest_outcome", {"completed": 1})(r, out)


def shutdown_mid_upload(r: dict[str, Any], out: Problems) -> None:
    for n in (1, 20):
        for to in ("backend", "memory"):
            part = r.get(f"{to}_{n}") or {}
            name = f"shutdown_mid_upload.{to}_{n}"
            only_outcome(name, "status_before", {"redeemed": n})(part, out)
            only_outcome(name, "status_after_restart", {"abandoned": n})(part, out)


SPECIFIC: dict[str, Callable[[dict[str, Any], Problems], None]] = {
    "header_bomb": header_bomb,
    "header_bomb_under_load": header_bomb_under_load,
    "epilogue_valid": epilogue_valid,
    "burst_over_cap": burst_over_cap,
    "policy_edges": policy_edges,
    "chaos": chaos,
    "digest_integrity": digest_integrity,
    "claim_race": claim_race,
    "redis_two_replicas": two_replicas("redis_two_replicas"),
    "sqlite_two_processes": two_replicas("sqlite_two_processes"),
    "error_details": error_details,
    "digest_format": digest_format,
    "filename_hygiene": filename_hygiene,
    "sink_mixed_failures": sink_mixed_failures,
    "raw_uploads": raw_uploads,
    "bearer_auth": bearer_auth,
    "bearer_resource": bearer_resource,
    "redis_outage": redis_outage,
    "redis_lost_replies": redis_lost_replies,
    "expired_tickets_fill_store": expired_tickets_fill_store,
    "greedy_user": greedy_user,
    "stuck_sink": stuck_sink,
    "shutdown_mid_upload": shutdown_mid_upload,
    "long_filenames": only_outcome("long_filenames", "upload_outcomes", {"completed": 20}),
    "headless_flow": all_flows_passed(
        "headless_flow", ("good", "early_retry", "proof_mismatch", "wrong_token")
    ),
    "destination_choice": all_flows_passed(
        "destination_choice", ("default", "archive", "not_offered", "url")
    ),
}


def check_run(path: Path, required: list[str], out: Problems, notes: list[str]) -> None:
    data = json.loads(path.read_text())
    scenarios = data.get("scenarios")
    if not isinstance(scenarios, dict) or not scenarios:
        out.append(f"{path}: no scenarios")
        return
    for name in required:
        if name not in scenarios:
            out.append(f"{name}: required but not in {path}")
        elif unsupported(scenarios[name]):
            out.append(f"{name}: required but reports supported: false")
    for name, result in scenarios.items():
        if not isinstance(result, dict):
            out.append(f"{name}: result is not an object")
            continue
        if unsupported(result):
            notes.append(f"skipped {name} (unsupported)")
            continue
        before = len(out)
        check_generic(name, result, out)
        if name in SPECIFIC and "harness_error" not in result:
            SPECIFIC[name](result, out)
        notes.append(f"{'FAIL' if len(out) > before else 'ok'} {name}")


def check_fuzz(path: Path, out: Problems) -> None:
    text = path.read_text().strip()
    try:
        report = ast.literal_eval(text.splitlines()[-1]) if text else None
    except (ValueError, SyntaxError):
        report = None
    if not isinstance(report, dict):
        out.append(f"fuzz: no result dict in {path}")
        return
    if not report.get("bodies"):
        out.append(f"fuzz.bodies = {report.get('bodies')!r}, expected some")
    for key in ("failed", "completed_with_wrong_bytes"):
        if report.get(key) != 0:
            out.append(f"fuzz.{key} = {report.get(key)!r}, expected 0 ({report.get('by_outcome')})")


def last_json_object(text: str) -> Any:
    """The report a flow script prints, even if a child process wrote lines before it."""
    decoder = json.JSONDecoder()
    found: Any = None
    for at in [0] + [i + 1 for i, ch in enumerate(text) if ch == "\n"]:
        if text.startswith("{", at):
            try:
                found = decoder.raw_decode(text, at)[0]
            except ValueError:
                continue
    return found


FLOWS = {
    "sep_flow": ("good", "mismatch", "oversize", "double", "other_owner"),
    "files_flow": (
        "good",
        "several",
        "race",
        "altered",
        "missing",
        "changed",
        "undeclared",
    ),
}


def check_flow(which: str, path: Path, out: Problems) -> None:
    report = last_json_object(path.read_text())
    if not isinstance(report, dict) or "scenarios" not in report:
        out.append(f"{which}: no report in {path}")
        return
    scenarios: dict[str, Any] = report["scenarios"]
    for name in FLOWS[which]:
        entry = scenarios.get(name)
        if not isinstance(entry, dict):
            out.append(f"{which}.{name} missing")
        elif (
            not entry.get("flows")
            or entry.get("failed") != 0
            or entry.get("passed") != entry.get("flows")
        ):
            errors = entry.get("errors", [])
            out.append(
                f"{which}.{name}: {entry.get('passed')}/{entry.get('flows')} passed, "
                f"{entry.get('failed')} failed {errors}"
            )
    backend = report.get("backend") or {}
    commits = backend.get("commits")
    expected = backend.get("expected_commits")
    matching = backend.get("commits_matching_sent_sha256")
    if not (commits == expected == matching) or not isinstance(commits, int):
        out.append(
            f"{which}.backend: {commits!r} commits, {expected!r} expected, "
            f"{matching!r} matching the bytes sent"
        )
    if report.get("all_passed") is not True:
        out.append(f"{which}.all_passed = {report.get('all_passed')!r}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("run", nargs="?", type=Path, help="JSON written by run.py")
    parser.add_argument("--require", default="", help="scenarios that must be present")
    parser.add_argument("--fuzz", type=Path, help="what fuzz.py printed")
    parser.add_argument("--sep-flow", type=Path, help="what sep_flow.py printed")
    parser.add_argument("--files-flow", type=Path, help="what files_flow.py printed")
    args = parser.parse_args()
    if not (args.run or args.fuzz or args.sep_flow or args.files_flow):
        parser.error("give a run.py JSON, --fuzz, --sep-flow or --files-flow")
    required = [n for n in args.require.split(",") if n]
    if required and not args.run:
        parser.error("--require needs a run.py JSON")

    problems: Problems = []
    notes: list[str] = []
    if args.run:
        check_run(args.run, required, problems, notes)
    if args.fuzz:
        check_fuzz(args.fuzz, problems)
        notes.append(f"{'FAIL' if any(p.startswith('fuzz') for p in problems) else 'ok'} fuzz")
    for which, path in (("sep_flow", args.sep_flow), ("files_flow", args.files_flow)):
        if path:
            check_flow(which, path, problems)
            failed = any(p.startswith(which) for p in problems)
            notes.append(f"{'FAIL' if failed else 'ok'} {which}")
    for note in notes:
        print(note)
    if problems:
        print(f"\n{len(problems)} invariant violation(s):", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print("\nall invariants hold")
    return 0


if __name__ == "__main__":
    sys.exit(main())
