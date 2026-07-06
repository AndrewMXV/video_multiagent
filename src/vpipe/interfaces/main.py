"""Process entrypoint.

`uvicorn vpipe.interfaces.main:app` serves the API; `python -m
vpipe.interfaces.main <cmd>` delegates to the Typer CLI.
"""
from __future__ import annotations

from vpipe.interfaces.api import create_app
from vpipe.interfaces.cli import app as cli_app

app = create_app()

if __name__ == "__main__":
    cli_app()
