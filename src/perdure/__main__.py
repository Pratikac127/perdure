"""Lets ``python -m perdure`` behave like the ``perdure`` command."""

from .cli import main

raise SystemExit(main())
