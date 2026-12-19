"""ai_triage - AI fix triage for open quarantine groups (ADVISORY ONLY, budget-capped, grounded).

For each (feed, rule family) group of OPEN quarantined records the model classifies the kind of follow-up and writes a short
suggestion. This module NEVER touches de45_quarantine, de45_quarantine_approvals or Silver: replay stays human-approved and
contract-driven. It only writes de45_ai_fix_suggestions.

Safeguards (same philosophy as ai_reporter):
* evidence is built only from platform tables; the prompt forbids numbers that are not in the evidence;
* every suggestion is CHECKED: numbers must appear in the evidence and action_class must be in a closed list;
* the model cannot suggest REVIEW_REPLAY_PROPOSAL for a group with no replayable proposal (checked in code);
* a group that fails a check - or any model failure / cap reached - gets a deterministic rule-based suggestion, tagged
  source=RULE_BASED_FALLBACK, so the pipeline never fails because of the AI endpoint.
"""
from __future__ import annotations

import json
import re
import uuid
from collections import OrderedDict

from ai_reporter import _ask, _calls_used, _log_call, numbers_in
from common import fq, sql_str
from support_tables import DDL

ACTIONS = ("REQUEST_CORRECTION_FROM_PRODUCER", "REVIEW_REPLAY_PROPOSAL", "CLOSE_AS_DUPLICATE", "INVESTIGATE_CONFLICT")

# deterministic fallback: rule family -> (action, suggestion, rationale)
_FALLBACK = {
    "unique_key": ("CLOSE_AS_DUPLICATE", "Confirm these are exact repeats of a row already seen in the same batch, then close without replay.",
                   "Same business key appears more than once in the batch."),
    "published_duplicate": ("CLOSE_AS_DUPLICATE", "Confirm they match the already-published row, then close without replay.",
                            "Identical to a row already in Silver."),
    "published_conflict": ("INVESTIGATE_CONFLICT", "Ask the producer which value is correct; the published row is kept until they confirm.",
                           "Same business key as a published row but different values."),
    "schema_missing_column": ("REQUEST_CORRECTION_FROM_PRODUCER", "Ask the producer to restore the mandatory column and resend the file.",
                              "A mandatory column is absent from the file."),
    "schema_extra_column": ("REQUEST_CORRECTION_FROM_PRODUCER", "Ask the producer whether the new column is intended; update the contract if so.",
                            "File carries a column not in the contract."),
    "malformed_record": ("REQUEST_CORRECTION_FROM_PRODUCER", "Ask the producer to resend the malformed line.", "Line could not be parsed."),
}
_DEFAULT = ("REQUEST_CORRECTION_FROM_PRODUCER", "Ask the producer to correct the value and resend; it cannot be repaired from trusted data.",
            "Value violates the contract and no trusted source exists to repair it.")


def collect_groups(spark) -> list[dict]:
    rows = [r.asDict() for r in spark.sql(f"""
        SELECT feed, r AS rule_key, count(*) n FROM {fq('de45_quarantine')} LATERAL VIEW explode(rules) t AS r
        WHERE status = 'OPEN' GROUP BY feed, r""").collect()]
    prop = {}
    for r in spark.sql(f"""SELECT feed, violation, count(*) n FROM {fq('de45_quarantine_approvals')}
                           WHERE replayable = true AND status = 'PENDING' GROUP BY feed, violation""").collect():
        prop[(r["feed"], str(r["violation"]))] = r["n"]          # only proposals still waiting for a human decision
    g: "OrderedDict[tuple, dict]" = OrderedDict()
    for r in sorted(rows, key=lambda x: (x["feed"], x["rule_key"])):
        rule, _, field = r["rule_key"].partition(":")
        d = g.setdefault((r["feed"], rule), {"feed": r["feed"], "rule_name": rule, "fields": [], "open_records": 0, "replayable_proposals": 0})
        d["fields"].append(field)
        d["open_records"] += r["n"]
    for d in g.values():                                          # once per group (not once per rule key)
        d["replayable_proposals"] = sum(v for (f, viol), v in prop.items() if f == d["feed"] and viol.split(":", 1)[0] == d["rule_name"])
    groups = sorted(g.values(), key=lambda d: (-d["open_records"], d["feed"], d["rule_name"]))
    for i, d in enumerate(groups, 1):
        d["gid"] = f"G{i}"
        d["fields"] = ",".join(sorted(set(d["fields"])))
    return groups


def render_evidence(groups: list[dict]) -> str:
    return "\n".join(f"GROUP {d['gid']}: feed={d['feed']} rule={d['rule_name']} fields={d['fields']} open_records={d['open_records']} "
                     f"replayable_proposals={d['replayable_proposals']}" for d in groups)


PROMPT = """You are a data-operations triage assistant for a utilities company. Below are groups of quarantined records
(rejected by a data contract). For EACH group choose the follow-up and write a short suggestion, using ONLY the EVIDENCE.
HARD RULES: (1) Any number you write must appear verbatim in the EVIDENCE; do not calculate or invent numbers.
(2) action_class must be exactly one of: REQUEST_CORRECTION_FROM_PRODUCER, REVIEW_REPLAY_PROPOSAL, CLOSE_AS_DUPLICATE, INVESTIGATE_CONFLICT.
(3) Use REVIEW_REPLAY_PROPOSAL only if replayable_proposals is greater than 0. Duplicates (unique_key, published_duplicate) -> CLOSE_AS_DUPLICATE.
published_conflict -> INVESTIGATE_CONFLICT. Otherwise REQUEST_CORRECTION_FROM_PRODUCER.
(4) You only advise: a human approves any replay. Return ONLY a raw JSON object (no markdown, no code fence):
{{"suggestions":[{{"id":"G1","action_class":"...","suggestion":"max 18 words","rationale":"max 14 words"}}, ...]}} with one entry per group id.

EVIDENCE:
{evidence}"""


_OBJ = re.compile(r'\{[^{}]*"id"\s*:\s*"G\d+"[^{}]*\}')


def parse_suggestions(raw: str) -> tuple[dict[str, dict], str]:
    """Parse the model reply. Whole-document parse first; if that fails, salvage every individually valid
    {"id": "G..", ...} object so one malformed entry cannot throw away the rest. Returns (answers, parse_note)."""
    clean = re.sub(r"```(?:json)?", "", raw or "")
    m = re.search(r"\{.*\}", clean, re.S)
    err = ""
    if m is not None:
        try:
            doc = json.loads(m.group(0))
            return {str(x.get("id")): x for x in doc.get("suggestions", []) if isinstance(x, dict)}, ""
        except json.JSONDecodeError as e:
            err = f"{e.msg} at char {e.pos}: ...{m.group(0)[max(0, e.pos - 60):e.pos + 30]!r}"
    got = {}
    for o in _OBJ.findall(clean):
        try:
            x = json.loads(o)
            got[str(x.get("id"))] = x
        except json.JSONDecodeError:
            continue
    return got, (f"full parse failed ({err}); salvaged {len(got)} objects" if err else f"no JSON object; salvaged {len(got)} objects")


def _fallback(d: dict) -> dict:
    a, s, r = _FALLBACK.get(d["rule_name"], _DEFAULT)
    if d["replayable_proposals"] > 0 and a == "REQUEST_CORRECTION_FROM_PRODUCER":
        a, s = "REVIEW_REPLAY_PROPOSAL", "A safe repair is proposed for some of these records; review it and approve the replay if it looks right."
        r = "A replayable repair proposal exists."
    return {"action_class": a, "suggestion": s, "rationale": r}


def generate_triage(spark, contracts: dict, run_id: str) -> dict:
    pol = contracts["policy"]
    model, cap = pol["ai_model"], pol["ai_call_hard_cap"]
    spark.sql(DDL["de45_ai_fix_suggestions"].replace("{t}", fq("de45_ai_fix_suggestions")))   # idempotent: older workspaces get the table too
    groups = collect_groups(spark)
    evidence = render_evidence(groups)
    ev_nums = numbers_in(evidence)
    answers: dict[str, dict] = {}
    note = ""
    for attempt in (1, 2):
        if not groups:
            note = "no open quarantine groups"
            break
        if _calls_used(spark) >= cap:
            note = f"AI call cap ({cap}) reached"
            break
        try:
            _log_call(spark, model, f"triage attempt {attempt}", run_id, "REQUESTED")
            raw = _ask(spark, model, PROMPT.format(evidence=evidence))
            got, pnote = parse_suggestions(raw)
            answers = {**answers, **got}                      # keep what earlier attempts already delivered
            if all(d["gid"] in answers for d in groups):
                note = pnote
                break
            note = f"attempt {attempt}: {len(answers)} of {len(groups)} groups answered" + (f"; {pnote}" if pnote else "")
        except Exception as e:  # noqa: BLE001
            note = f"AI unavailable: {type(e).__name__}: {str(e)[:200]}"
            break
    rows, n_ai, rejected = [], 0, []
    for d in groups:
        a = answers.get(d["gid"])
        res, source = _fallback(d), "RULE_BASED_FALLBACK"
        if a:
            text = f"{a.get('suggestion', '')} {a.get('rationale', '')}"
            ok = (a.get("action_class") in ACTIONS
                  and not (numbers_in(text) - ev_nums)
                  and not (a.get("action_class") == "REVIEW_REPLAY_PROPOSAL" and d["replayable_proposals"] == 0)
                  and bool(str(a.get("suggestion", "")).strip()))
            if ok:
                res, source = {k: str(a[k]) for k in ("action_class", "suggestion", "rationale")}, "AI_GROUNDED"
                n_ai += 1
            else:
                rejected.append(d["gid"])
        rows.append((d, res, source))
    for d, res, source in rows:
        spark.sql(f"""INSERT INTO {fq('de45_ai_fix_suggestions')} SELECT {sql_str(uuid.uuid4().hex[:12])}, {sql_str(run_id)}, current_timestamp(),
            {sql_str(d['feed'])}, {sql_str(d['rule_name'])}, {sql_str(d['fields'])}, {d['open_records']}, {d['replayable_proposals']},
            {sql_str(res['action_class'])}, {sql_str(res['suggestion'])}, {sql_str(res['rationale'])}, {sql_str(source)},
            {sql_str(model if source == 'AI_GROUNDED' else None)}, {sql_str(evidence)}""")
    return {"groups": len(groups), "ai_grounded": n_ai, "fallback": len(groups) - n_ai, "rejected_by_checks": rejected, "note": note,
            "evidence": evidence, "rows": [(d, r, s) for d, r, s in rows]}
