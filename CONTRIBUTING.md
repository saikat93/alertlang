# Local development

From a clean checkout, use a virtual environment with Python 3.11+.

```bash
python -m pip install -e ".[dev,postgres,openai,telemetry]"
python -m ruff check .
python -m mypy src
python -m pytest -q
python -m benchmarks.prompts
python -m build
python -m twine check dist/*
```

Set `ALERTLANG_TEST_DSN` to a disposable local PostgreSQL database to run the eight-worker test. Avoid shared environments because workers claim all due rules. Set the host explicitly to a loopback address or Unix socket. The offline prompt suite includes 105 generated examples in three domains. It measures a constrained grammar. Opt in to paid synthetic model evaluation with `python -m benchmarks.prompts --live --budget 105` after setting `OPENAI_API_KEY` and `ALERTLANG_MODEL`. Review every mismatch, including rejected and ambiguous requests.

## Release procedure

Build from a clean tag matching the package version. Verify the license, package name, metadata, dependency licenses, migrations, tests and changelog. Install the wheel and source distribution separately outside the checkout. Run the demo and a disposable database migration. Record checksums and observed limits in the prerelease.

For a registry release, first configure trusted publishing and protected environments named `testpypi` and `pypi` with required reviewers. Dispatch the registry workflow from a reviewed tag only. Rehearse TestPyPI before approving PyPI. Verify distribution contents and test fresh version-pinned and default installations. Keep publishing credentials out of the repository.
