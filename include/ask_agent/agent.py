"""Ask agent: plain-English questions in, a table and a plain-English answer out.

For each question:

1. Write SQL     An LLM (OpenRouter) writes one read-only query, given the table schemas,
                 the business rules in semantic_layer.md, and the last few questions.
2. Check it      Code rejects anything that isn't a single SELECT on the gold or
                 intermediate schemas, and adds a row limit.
3. Run it        On Databricks. If the database returns an error, the LLM sees the error
                 and gets up to two tries to fix the query.
4. Answer        The LLM explains the result rows in a few sentences, using only those rows.
5. Number check  Every number in the answer must appear in the rows (or the question).

Everything is logged to transcripts.jsonl, so wrong answers can be reviewed and the
semantic layer improved.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

HERE = Path(__file__).parent
OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions"
ALLOWED_SCHEMAS = {"gold", "intermediate"}
MAX_ROWS = 200
FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|copy|"
    r"optimize|vacuum|call|refresh|use|set|read_files|list)\b|/volumes/", re.IGNORECASE)
TABLE_REF = re.compile(r"\bpredictions\s*\.\s*(\w+)\s*\.\s*(\w+)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Backends: where queries run
# ---------------------------------------------------------------------------

class DatabricksBackend:
    def __init__(self):
        from databricks import sql  # pip install databricks-sql-connector

        self.conn = sql.connect(
            server_hostname=os.environ["DATABRICKS_HOST"].removeprefix("https://"),
            http_path=os.environ["DATABRICKS_HTTP_PATH"],
            access_token=os.environ["DATABRICKS_TOKEN"],
        )

    def query(self, sql_text: str) -> pd.DataFrame:
        with self.conn.cursor() as cursor:
            cursor.execute(sql_text)
            columns = [c[0] for c in cursor.description]
            return pd.DataFrame(cursor.fetchall(), columns=columns)

    def schema(self) -> str:
        rows = self.query("""
            SELECT table_schema, table_name, column_name, data_type
            FROM predictions.information_schema.columns
            WHERE table_schema IN ('gold', 'intermediate') AND column_name NOT LIKE '\\_%'
            ORDER BY table_schema, table_name, ordinal_position
        """)
        lines = []
        for (schema, table), cols in rows.groupby(["table_schema", "table_name"], sort=False):
            col_text = ", ".join(f"{c} {t}" for c, t in zip(cols["column_name"], cols["data_type"]))
            lines.append(f"predictions.{schema}.{table}: {col_text}")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Guardrails
# ---------------------------------------------------------------------------

class UnsafeQuery(Exception):
    pass


def check_sql(sql_text: str) -> str:
    """Allow one read-only query over gold and intermediate tables; add a row limit."""
    sql_text = sql_text.strip().rstrip(";").strip()
    if ";" in sql_text:
        raise UnsafeQuery("only one statement is allowed")
    first_word = sql_text.split(None, 1)[0].lower() if sql_text else ""
    if first_word not in ("select", "with"):
        raise UnsafeQuery("only SELECT queries are allowed")
    match = FORBIDDEN.search(sql_text)
    if match:
        raise UnsafeQuery(f"'{match.group(0)}' is not allowed")
    refs = TABLE_REF.findall(sql_text)
    if not refs:
        raise UnsafeQuery("use fully qualified names like predictions.gold.<table>")
    bad = {s for s, _ in refs if s.lower() not in ALLOWED_SCHEMAS}
    if bad:
        raise UnsafeQuery(f"schema(s) {sorted(bad)} are not allowed; use gold or intermediate")
    if not re.search(r"\blimit\s+\d+\s*$", sql_text, re.IGNORECASE):
        sql_text += f"\nLIMIT {MAX_ROWS}"
    return sql_text


# ---------------------------------------------------------------------------
# LLM calls
# ---------------------------------------------------------------------------

def call_llm(messages: list[dict], model: str, json_schema: dict | None = None) -> str:
    body = {"model": model, "messages": messages, "temperature": 0}
    if json_schema:
        body["response_format"] = {"type": "json_schema", "json_schema": json_schema}
    response = requests.post(
        OPENROUTER_URL,
        headers={"Authorization": f"Bearer {os.environ['OPENROUTER_API_KEY']}",
                 "Content-Type": "application/json"},
        json=body, timeout=120,
    )
    if not response.ok:
        raise RuntimeError(f"OpenRouter returned HTTP {response.status_code}: {response.text[:300]}")
    return response.json()["choices"][0]["message"]["content"]


SQL_SCHEMA = {
    "name": "sql_plan",
    "strict": True,
    "schema": {
        "type": "object",
        "properties": {
            "needs_clarification": {"type": "boolean"},
            "clarifying_question": {"type": "string"},
            "sql": {"type": "string"},
            "assumptions": {"type": "array", "items": {"type": "string"}},
        },
        "required": ["needs_clarification", "clarifying_question", "sql", "assumptions"],
        "additionalProperties": False,
    },
}

SQL_PROMPT = """You turn questions about NBA prediction models into one Databricks SQL query.

Rules:
- One read-only SELECT (CTEs are fine). Databricks / Spark SQL dialect.
- Use fully qualified names: predictions.gold.<table> or predictions.intermediate.<table>.
- Use only tables and columns listed below. Never invent a column.
- Return the rows that answer the question directly, with readable column names, sorted usefully.
- If the question is truly ambiguous, set needs_clarification=true and ask one short question
  (leave sql empty). Otherwise make a sensible assumption and list it in assumptions.

Business rules:
{semantic_layer}

Tables and columns:
{schema}"""

ANSWER_PROMPT = """You explain query results about NBA prediction models in plain English.

Use ONLY the result rows provided. Never compute new numbers (no totals, averages or
differences that aren't in the rows); quote numbers as they appear, rounded if needed.
Answer the question in 2 to 4 sentences, leading with the direct answer. If the rows are
empty, say no data matched and suggest why (for example, no graded games on that date).
Mention a stated assumption if it changes the meaning. No markdown tables; the table is shown separately."""


# ---------------------------------------------------------------------------
# Number check (same idea as the report agent)
# ---------------------------------------------------------------------------

NUMBER = re.compile(r"(?<![A-Za-z0-9_.,])[-+]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?![A-Za-z0-9_])")
DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")


def unverified_numbers(text: str, rows: pd.DataFrame, question: str) -> list[str]:
    allowed = []
    for value in rows.to_numpy().ravel().tolist():
        if isinstance(value, (int, float)) and not isinstance(value, bool) and pd.notna(value):
            allowed += [float(value), abs(float(value))]
            if abs(value) <= 1:
                allowed.append(round(abs(value) * 100, 1))
        elif isinstance(value, str):
            allowed += [abs(float(n.replace(",", ""))) for n in NUMBER.findall(DATE.sub("", value))]
    allowed += [abs(float(n.replace(",", ""))) for n in NUMBER.findall(question)]
    allowed.append(float(len(rows)))

    missing = []
    for raw in NUMBER.findall(DATE.sub("", text)):
        n = abs(float(raw.replace(",", "")))
        if n <= 10 and n == int(n):
            continue
        decimals = len(raw.split(".")[1]) if "." in raw else 0
        if not any(abs(n - a) <= 0.5 * 10 ** -decimals + 1e-9 for a in allowed):
            missing.append(raw)
    return list(dict.fromkeys(missing))


# ---------------------------------------------------------------------------
# The agent
# ---------------------------------------------------------------------------

@dataclass
class Answer:
    question: str
    sql: str = ""
    rows: pd.DataFrame = field(default_factory=pd.DataFrame)
    text: str = ""
    assumptions: list[str] = field(default_factory=list)
    unverified: list[str] = field(default_factory=list)
    clarifying_question: str = ""
    error: str = ""


class AskAgent:
    def __init__(self, backend=None, model: str | None = None, max_fixes: int = 2,
                 transcript: Path = HERE / "transcripts.jsonl"):
        self.backend = backend or DatabricksBackend()
        self.model = model or os.environ.get("OPENROUTER_MODEL")
        if not self.model:
            raise SystemExit("Set OPENROUTER_MODEL (for example anthropic/claude-sonnet-5.5).")
        self.max_fixes = max_fixes
        self.transcript = transcript
        self.history: list[dict] = []
        self.system_sql = SQL_PROMPT.format(
            semantic_layer=(HERE / "semantic_layer.md").read_text(),
            schema=self.backend.schema(),
        )

    def _history_messages(self) -> list[dict]:
        """The last 3 questions and their SQL, so follow-ups like 'now just Boston' work."""
        messages = []
        for turn in self.history[-3:]:
            messages.append({"role": "user", "content": turn["question"]})
            messages.append({"role": "assistant", "content": json.dumps(
                {"needs_clarification": False, "clarifying_question": "", "sql": turn["sql"], "assumptions": []})})
        return messages

    def ask(self, question: str) -> Answer:
        result = Answer(question=question)
        messages = [{"role": "system", "content": self.system_sql}, *self._history_messages(),
                    {"role": "user", "content": question}]

        for attempt in range(self.max_fixes + 1):
            plan = json.loads(call_llm(messages, self.model, SQL_SCHEMA))
            if plan["needs_clarification"]:
                result.clarifying_question = plan["clarifying_question"]
                self._log(result)
                return result
            result.assumptions = plan["assumptions"]
            try:
                result.sql = check_sql(plan["sql"])
                result.rows = self.backend.query(result.sql)
                result.error = ""
                break
            except Exception as exc:  # unsafe SQL or a database error: let the LLM fix it
                result.sql, result.error = plan["sql"], f"{type(exc).__name__}: {str(exc)[:500]}"
                messages += [{"role": "assistant", "content": json.dumps(plan)},
                             {"role": "user", "content": f"That query failed: {result.error}\nFix it."}]

        if result.error:
            result.text = "I couldn't write a query that runs for that question. Try rephrasing it."
            self._log(result)
            return result

        preview = result.rows.head(50).to_csv(index=False)
        result.text = call_llm([
            {"role": "system", "content": ANSWER_PROMPT},
            {"role": "user", "content": (f"Question: {question}\nAssumptions: {result.assumptions}\n"
                                         f"Rows returned: {len(result.rows)}\nResult (CSV):\n{preview}")},
        ], self.model).strip()
        result.unverified = unverified_numbers(result.text, result.rows, question)

        self.history.append({"question": question, "sql": result.sql})
        self._log(result)
        return result

    def _log(self, result: Answer) -> None:
        record = {
            "at": datetime.now(timezone.utc).isoformat(), "model": self.model,
            "question": result.question, "sql": result.sql, "rows": len(result.rows),
            "answer": result.text, "assumptions": result.assumptions,
            "unverified": result.unverified, "clarifying_question": result.clarifying_question,
            "error": result.error,
        }
        with self.transcript.open("a") as f:
            f.write(json.dumps(record) + "\n")
