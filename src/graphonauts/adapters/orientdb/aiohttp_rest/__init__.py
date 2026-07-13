"""aiohttp REST client adapter for OrientDB.

Async HTTP access to the same OrientDB server the ``aioorient`` adapter
talks to over the binary protocol. The intent is to expose the
HTTP-vs-binary throughput comparison the project author motivated
writing ``aioorient`` with -- both clients hit the same engine on the
same compose, so the only differing variable is the transport.
"""
