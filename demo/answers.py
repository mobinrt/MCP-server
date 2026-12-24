"""Measure field accuracy and abstention via a real MCP client and optional model."""

import asyncio
import json
import sys

from evidence import client, store

CASES = [
    ("Mehr Hospital", "city", "Tehran [p1]"),
    ("science journals", "city", "Tehran [p7]"),
    ("cycling", "name", "River Park [p10]"),
    ("کتابخانه", "city", "تهران [p4]"),
    ("کلینیک نور", "category", "درمانگاه [p3]"),
    ("موزه هنر", "city", "شیراز [p6]"),
    ("quantum computing", "name", None),
    ("volcanic lava", "city", None),
    ("ساختار اتم", "city", None),
    ("قله اورست", "name", None),
]


async def evaluate(model=False):
    correct = abstain = wrong = withheld = 0
    async with client.client() as c:
        for query, column, expected in CASES:
            res = await c.call_tool(
                "search_csv", dict(dataset="places", query=query, top_k=3)
            )
            if res.is_error:
                raise RuntimeError("Search failed")
            result = store.Results.model_validate(res.structured_content)
            answer = (
                await client.summarize(query, result, column=column)
                if model
                else client.extract(result, column)
            )
            declined = answer.startswith("Answer withheld.") or answer == "No evidence."
            if not expected and declined:
                abstain += 1
            elif expected and answer == expected:
                correct += 1
            elif declined:
                withheld += 1
            else:
                wrong += 1
            print(query, answer, flush=True)
    print(
        json.dumps(
            dict(
                correct=correct,
                abstained_on_negative=abstain,
                wrong=wrong,
                withheld_on_positive=withheld,
            )
        )
    )
    if not model and (correct < 5 or abstain < 3 or wrong > 1):
        sys.exit("Grounded answer acceptance failed")


if __name__ == "__main__":
    asyncio.run(evaluate("--model" in sys.argv))
