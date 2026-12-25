# Contributing to multids

Thanks for taking the time to contribute! This document covers development setup, testing, and the pull request
process.

## Development setup

```bash
git clone https://github.com/aljasem-tech/multids.git
cd multids

# Create a virtual environment (Python 3.11+)
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate

# Install in editable mode with dev dependencies
pip install -e '.[all]'
pip install pytest pytest-asyncio pytest-cov mypy ruff build twine pre-commit
```

Install the pre-commit hooks:

```bash
pre-commit install
```

## Running tests

```bash
# Unit and contract tests (no live services required)
pytest

# Integration tests (require live services; they skip cleanly if unset)
pytest tests/integration
```

CI measures coverage of the unit tests (`pytest --cov`) and fails below the minimum set in `pyproject.toml`.

To run the tests against real AWS, Azure and Google Cloud accounts, see [Cloud tests](docs/cloud-tests.md).

The live SQL tests read `MULTIDS_POSTGRES_URL`, `MULTIDS_MYSQL_URL` and `MULTIDS_MSSQL_DSN`. Transfers between databases
are tested when both variables of a pair are set.

The other live tests read these variables. The container and the bucket must exist:

| Service              | Variables                                                                                  |
|----------------------|--------------------------------------------------------------------------------------------|
| S3                   | `MULTIDS_S3_TEST_BUCKET`, and `AWS_ENDPOINT_URL` for an emulator                            |
| Azure Blob Storage   | `MULTIDS_AZURE_CONNECTION_STRING`, `MULTIDS_AZURE_TEST_CONTAINER`                           |
| Google Cloud Storage | `MULTIDS_GCS_TEST_BUCKET`, and `STORAGE_EMULATOR_HOST` for an emulator                      |
| Redis                | `MULTIDS_REDIS_URL`                                                                        |
| OpenSearch           | `OPENSEARCH_URL`                                                                           |

`poetry.lock` pins the development environment. Run `poetry lock` after changing dependencies in `pyproject.toml`. It
does not affect users: they get the version ranges from `pyproject.toml`.

## Code quality

The project uses `ruff` for linting, `black` for formatting, `isort` for import sorting, and `mypy` for type
checking. All are enforced by pre-commit and in CI:

```bash
pre-commit run --all-files

# Or run individually:
ruff check .
mypy src/multids
```

## Pull request process

1. Fork the repo and create your branch from `main`.
2. Add tests for any new behaviour.
3. Update documentation (`README.md`, `docs/`, docstrings) when you change public APIs.
4. Ensure `pytest`, `ruff`, and `mypy` all pass.
5. Open a pull request.

## License

By contributing, you agree that your contributions are licensed under the MIT License.
