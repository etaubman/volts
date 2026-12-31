"""Disposable named-queue exercise. Loopback only."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

from volts_client import VoltsSession

URL = os.environ["VOLTS_WS_URL"]
TOKEN = os.environ["VOLTS_TOKEN"]
QUEUE = os.environ.get("VOLTS_QUEUE", "jobs")
EFFECTS = Path(os.environ.get("VOLTS_EFFECTS", "effects.json"))


def load_effects() -> dict:
    if EFFECTS.exists():
        return json.loads(EFFECTS.read_text())
    return {}


def save_effects(effects: dict) -> None:
    EFFECTS.write_text(json.dumps(effects, indent=2) + "\n")


async def main() -> None:
    async with VoltsSession(URL, dx=True, token=TOKEN) as session:
        queue = session.queue(QUEUE)
        claimed = await queue.claim()
        if not claimed:
            print("empty claim")
            return
        delivery = claimed[0]
        effects = load_effects()
        if delivery.job_id not in effects:
            effects[delivery.job_id] = delivery.payload
            save_effects(effects)
        await delivery.complete()
        print("completed", delivery.job_id)


if __name__ == "__main__":
    asyncio.run(main())
