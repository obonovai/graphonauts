"""pyorientdb sync client adapter -- sync binary protocol over the legacy driver.

Paired with the async ``aioorient`` adapter for the project author's
own sync-vs-async deep-dive on the OrientDB binary protocol. Same
server, same SQL, same wire format -- only the client surface
differs (and the underlying socket library).
"""
