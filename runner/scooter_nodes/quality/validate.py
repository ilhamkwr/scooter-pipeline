"""quality.validate — rule-based validation with fail / warn / quarantine actions."""

from __future__ import annotations

from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import safe_expression
from scooter_nodes.registry import register

RULE_TYPES = ["not_null", "unique", "range", "regex", "referential", "expression"]


@register("quality.validate")
class ValidateNode(BaseNode):
    category = "quality"
    title = "Validate"
    description = "Aturan: not_null, unique, range, regex, referential, expression. Aksi: fail / warn / quarantine."
    inputs = ["in"]
    outputs = ["out", "rejected"]
    config_schema = {
        "type": "object",
        "required": ["rules"],
        "properties": {
            "action": {
                "type": "string",
                "enum": ["fail", "warn", "quarantine"],
                "default": "quarantine",
                "title": "Action on violation",
                "description": "fail = job gagal; warn = catat metrik; quarantine = baris gagal ke port rejected.",
            },
            "rules": {
                "type": "array",
                "title": "Rules",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["type"],
                    "properties": {
                        "type": {"type": "string", "enum": RULE_TYPES, "title": "Rule type"},
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "min": {"type": "number", "title": "Min (range)"},
                        "max": {"type": "number", "title": "Max (range)"},
                        "pattern": {"type": "string", "title": "Regex pattern"},
                        "values": {"type": "array", "items": {"type": "string"}, "title": "Allowed values (referential)"},
                        "condition": {"type": "string", "title": "Condition (expression, must be true)"},
                        "name": {"type": "string", "title": "Rule label"},
                    },
                },
            },
        },
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        return {"out": src, "rejected": src}

    def _rule_predicates(self, df, rules: List[dict]):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        predicates = []  # (label, ok_column_expr) where ok is boolean "passes"
        for i, rule in enumerate(rules):
            rtype = rule.get("type")
            label = rule.get("name") or f"{rtype}"
            column = rule.get("column")
            if rtype == "expression":
                cond = F.expr(safe_expression(rule.get("condition"), "condition"))
                ok = F.coalesce(cond, F.lit(False))
            else:
                if not column:
                    raise NodeExecutionError(f"validate: rule #{i + 1} ({rtype}) needs a column")
                if column not in df.columns:
                    raise NodeExecutionError(f"validate: column '{column}' not found")
                c = F.col(column)
                if rtype == "not_null":
                    ok = c.isNotNull()
                elif rtype == "unique":
                    w = Window.partitionBy(column)
                    ok = F.count("*").over(w) == 1
                elif rtype == "range":
                    bounds = []
                    if rule.get("min") is not None:
                        bounds.append(c >= F.lit(rule["min"]))
                    if rule.get("max") is not None:
                        bounds.append(c <= F.lit(rule["max"]))
                    if not bounds:
                        ok = F.lit(True)
                    else:
                        cond = bounds[0]
                        for b in bounds[1:]:
                            cond = cond & b
                        # nulls are handled by the not_null rule, so range must
                        # not double-count them as violations
                        ok = c.isNull() | cond
                elif rtype == "regex":
                    ok = c.isNull() | F.coalesce(c.rlike(str(rule.get("pattern", ""))), F.lit(False))
                elif rtype == "referential":
                    allowed = [str(v) for v in (rule.get("values") or [])]
                    ok = c.isNotNull() & c.cast("string").isin(allowed)
                else:
                    raise NodeExecutionError(f"validate: unsupported rule type '{rtype}'")
            predicates.append((label, ok))
        return predicates

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        df = inputs["in"]
        rules = config.get("rules") or []
        action = config.get("action", "quarantine")
        if not rules:
            raise NodeExecutionError("quality.validate needs at least one rule")

        predicates = self._rule_predicates(df, rules)
        flags = []
        for i, (label, ok) in enumerate(predicates):
            df = df.withColumn(f"_scooter_ok_{i}", ok.cast("boolean"))
            flags.append(f"_scooter_ok_{i}")
        all_ok = F.col(flags[0])
        for f in flags[1:]:
            all_ok = all_ok & F.col(f)

        stats = {}
        for i, (label, _) in enumerate(predicates):
            stats[label] = int(df.filter(~F.col(f"_scooter_ok_{i}")).count())
        violations = sum(stats.values())
        ctx.metrics["rules"] = stats
        ctx.metrics["violations"] = violations

        passing = df.filter(all_ok).drop(*flags)
        failing = df.filter(~all_ok).drop(*flags)

        if action == "fail" and violations > 0:
            detail = ", ".join(f"{k}={v}" for k, v in stats.items() if v)
            raise NodeExecutionError(f"quality.validate failed: {violations} violation(s) ({detail})")
        if action == "quarantine":
            return {"out": passing, "rejected": failing}
        # warn: keep everything, rejected is empty with the same schema
        return {"out": df.drop(*flags), "rejected": df.drop(*flags).limit(0)}
