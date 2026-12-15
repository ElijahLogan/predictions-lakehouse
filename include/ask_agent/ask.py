"""Ask questions about your models in the terminal.

    python ask.py                      # interactive
    python ask.py "who led points yesterday?"
    python ask.py --show-sql           # also print the SQL for each answer
"""

from __future__ import annotations

import argparse

from agent import AskAgent


def show(answer, show_sql: bool) -> None:
    if answer.clarifying_question:
        print(f"\n? {answer.clarifying_question}\n")
        return
    if show_sql or answer.error:
        print(f"\n--- SQL ---\n{answer.sql}\n")
    if answer.error:
        print(f"Error: {answer.error}\n")
    if not answer.rows.empty:
        print(answer.rows.head(25).to_markdown(index=False))
        if len(answer.rows) > 25:
            print(f"... {len(answer.rows) - 25} more rows")
    print(f"\n{answer.text}")
    if answer.assumptions:
        print(f"\nAssumed: {'; '.join(answer.assumptions)}")
    if answer.unverified:
        print(f"\nCheck these numbers, they're not in the results: {', '.join(answer.unverified)}")
    print()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("question", nargs="*")
    parser.add_argument("--show-sql", action="store_true")
    args = parser.parse_args()

    agent = AskAgent()
    if args.question:
        show(agent.ask(" ".join(args.question)), args.show_sql)
        return

    print("Ask about your models (empty line or Ctrl+C to quit).")
    while True:
        try:
            question = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not question:
            break
        show(agent.ask(question), args.show_sql)


if __name__ == "__main__":
    main()
