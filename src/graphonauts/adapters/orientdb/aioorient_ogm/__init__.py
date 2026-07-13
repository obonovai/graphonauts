"""OrientDB OGM tier built on aioorient's declarative OGM layer.

Shares the same binary-protocol transport as the raw ``aioorient``
adapter and the same OrientDB server; the differentiator is the
client-side hydration path. The raw adapter returns dict-style rows
straight off the wire; this adapter routes every result through
typed ``Node`` / ``Edge`` subclasses declared in ``models.py`` and
queried via the ``Graph.query(...).where(...).first/all()`` chain.

The OGM hydration cost is the headline OGM-tax measurement against
the raw binary adapter -- both clients hit the same wire on the same
load, so the only differing variable is what happens client-side
after the row bytes land.

Lives in the project author's own ``aioorient`` package alongside the
raw binary client; the spec marks both as "authoritative" -- driver
bugs surface as findings.
"""
