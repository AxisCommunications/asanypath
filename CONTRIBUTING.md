# Contributing to AsAnyPath

Thank you for contributing to AsAnyPath.

## Getting Started

Use Python 3.11 or newer and install the development dependencies:

```bash
uv sync --extra dev
uv pip install --reinstall --no-cache rust/
```

Optionally install the repository's pre-commit hooks to run formatting and
linting checks before each commit:

```bash
uv run pre-commit install
```

Run the focused tests for your change, then the full suite before opening a pull
request:

```bash
uv run --extra dev pytest -vx tests/
uvx ruff check --fix
uvx ruff format
cargo check --manifest-path rust/Cargo.toml
```

## Test organization

- `tests/contracts/` tests public behavior across applicable backends. Parameterize
  backend cases, including explicit checks for unsupported behavior where relevant.
- `tests/backends/` tests protocol-specific behavior, such as signing, request
  encoding, and provider-specific errors.
- `tests/components/` tests shared implementation components and user interfaces.
  Some existing modules still mix these categories; move individual tests to the
  appropriate category when consolidating them.
- `tests/helpers.py` and `tests/conftest.py` provide shared factories and fixtures.
  Test modules should not import helpers from other test modules.

Keep unit tests independent of external services and credentials. Use mocks or
loopback servers for protocol tests; mock transport boundaries rather than the
public behavior under test. Contract fixtures must explicitly identify which
backends they cover and must not silently skip unsupported behavior.

For example, run the rename contract or the S3-specific tests with:

```bash
uv run pytest tests/contracts/test_rename.py
uv run pytest tests/backends/test_s3.py
```

## Pull Requests

Keep pull requests focused and include tests for changed behavior. Preserve
compatibility with Python 3.11 through 3.15. Describe user-visible changes and
document new configuration, credentials, or backend behavior in the README.

Do not include credentials, private endpoints, customer data, or other
confidential information in issues, commits, tests, or pull requests. Report
security issues privately as described in the [security policy](https://github.com/AxisCommunications/asanypath/security/policy).

By contributing, you agree that your contributions are licensed under the
[MIT License](LICENSE).