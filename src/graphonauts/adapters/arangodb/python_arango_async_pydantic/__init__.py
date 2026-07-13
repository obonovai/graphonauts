"""ArangoDB async OGM tier -- python-arango-async + pydantic hydration.

Same async driver as the raw ``python_arango_async`` adapter; the
OGM-ness lives in ``queries.py``, where each row returned by AQL is
parsed through a pydantic ``BaseModel`` before being handed back to
the runner. The validation step is exactly the cost the OGM-tax
comparison wants to surface against the raw baseline.
"""
