"""Official nebula3-python Thrift client, native sync surface.

Paired with the ``nebula3_wrapped_async`` adapter so the
sync-vs-wrapped-async comparison lands on a single library: same Thrift
transport, same nGQL, same graphd -- only the surface differs. The
wrapped-async sibling
bridges nebula3-python's sync Thrift calls onto the asyncio loop via
``asyncio.to_thread``; this adapter exposes the calls directly,
without that bridge, and is the apples-to-apples baseline against
which the wrapping cost is measured.
"""
