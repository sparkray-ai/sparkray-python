# Contributing to `sparkray` (Python SDK)

Thank you for your interest in improving the official SparkRay Python SDK.

## Getting Started

1. Fork the repository and clone your fork locally.
2. Ensure you are running Python 3.11 or later.
3. Install in editable mode and run the test suite:

```bash
python -m pip install -e .
python -m unittest discover -s tests -p 'test_*.py' -v
python scripts/check_contract.py
python scripts/check_readme.py
```

## Making Changes

- Keep runtime dependencies at zero — the client uses the Python standard library only.
- Follow the Ruff lint rules configured in `pyproject.toml` (`ruff check .`).
- Add or update unit tests in `tests/` for every behavioral change or bug fix. Tests must run offline without calling live APIs.
- Keep all monetary comparisons exact using `Decimal` or integer nanodollars rather than floating-point math.
- Do not include real API keys, tokens, or personal credentials in tests, fixtures, or commits.

## Submitting a Pull Request

1. Create a focused branch from `main` with a clear commit message.
2. Verify all unit tests, contract checks, README checks, and Ruff lint pass cleanly.
3. Open a pull request against `main` describing the motivation, behavior change, and verification steps.

## Reporting Bugs and Feature Requests

Open an issue on [GitHub Issues](https://github.com/sparkray-ai/sparkray-python/issues) with reproduction steps, Python version, and SDK version.

## Security

Do **not** open public issues for security vulnerabilities. Report them privately according to [SECURITY.md](SECURITY.md).

## Code of Conduct

Participation in this project is governed by the [SparkRay Code of Conduct](https://github.com/sparkray-ai/.github/blob/main/CODE_OF_CONDUCT.md).
