"""Concrete workers for the vertical slice.

Each worker is a pure `(task, ctx) -> WorkerResult` function; the generic
`WorkerRunner` (core/runner.py) owns claim/dedup/commit/ack. Workers never
commit, ack, or dedup themselves.
"""
