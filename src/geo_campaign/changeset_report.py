"""Turn `aws cloudformation describe-change-set` JSON into a Markdown pull-request comment.

Usage:
    aws cloudformation describe-change-set ... > changeset.json
    python -m geo_campaign.changeset_report changeset.json > comment.md
"""

from __future__ import annotations

import json
import sys

ICONS = {"Add": "➕", "Modify": "✏️", "Remove": "🗑️", "Import": "📥", "Dynamic": "❓"}


def _replacement(change: dict) -> str:
    value = change.get("Replacement", "")
    return {"True": "**yes**", "Conditional": "maybe", "False": "no"}.get(value, "")


def to_markdown(change_set: dict) -> str:
    changes = [c["ResourceChange"] for c in change_set.get("Changes", []) if "ResourceChange" in c]
    if not changes:
        return "### Infrastructure preview\n\nNo infrastructure changes."

    stack = change_set.get("StackName", "the stack")
    lines = [
        "### Infrastructure preview",
        "",
        f"Merging would change **{len(changes)}** resource(s) in `{stack}`:",
        "",
        "| | Action | Resource | Type | Replaced? |",
        "|---|---|---|---|---|",
    ]
    for c in changes:
        lines.append(
            f"| {ICONS.get(c['Action'], '')} | {c['Action']} | `{c['LogicalResourceId']}` "
            f"| {c['ResourceType']} | {_replacement(c)} |"
        )

    removals = [c["LogicalResourceId"] for c in changes if c["Action"] == "Remove"]
    replacements = [c["LogicalResourceId"] for c in changes if c.get("Replacement") == "True"]
    if removals or replacements:
        lines += ["", "> **Review carefully:**"]
        if removals:
            lines.append(f"> - will be deleted: {', '.join(f'`{r}`' for r in removals)}")
        if replacements:
            lines.append(
                "> - will be replaced (new physical resource, data may be lost): "
                + ", ".join(f"`{r}`" for r in replacements)
            )
    lines += ["", "<sub>Preview only: nothing has been deployed.</sub>"]
    return "\n".join(lines)


def main() -> None:
    with open(sys.argv[1]) as fh:
        print(to_markdown(json.load(fh)))


if __name__ == "__main__":
    main()
