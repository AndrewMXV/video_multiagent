"""Core seam ports — pure ABCs/Protocols with zero infrastructure imports.

Concrete adapters live under ``persistence/``, ``eventbus/``, and ``plugins/``
and are named only in ``composition/``. Nothing in this package may import
SQLAlchemy, FastAPI, Redis, or any concrete adapter.
"""
