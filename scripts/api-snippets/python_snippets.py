"""Compile-checked Python snippets for the API reference."""

from volts_client.session import VoltsSession


async def snippets(session: VoltsSession) -> None:
    await session.open()
    await session.publish("S-1048", {"status": "ONLINE", "value": "0"}, topic="sensors")
    await session.subscribe_sow("online", "sensors", where="/status = 'ONLINE'")
    await session.unsubscribe("online")
    session.supports("snapshot")
    session.topic("sensors")
    await session.receive()
    await session.close()
