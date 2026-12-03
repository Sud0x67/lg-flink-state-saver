# Publishing lg-flink-state-saver

The distribution name is `lg-flink-state-saver`; the import name is
`lg_flink_state_saver`.
Pushing `main` runs CI only. The GitHub Actions publishing workflow runs when a
version tag is pushed. Manual uploads are also supported, as described below.

## Validate a release

Install the development, agent, and Flink extras, with Python 3.11 and Java 21.
From the repository root, run:

```bash
ruff check .
ruff format --check .
mypy
pytest
python -m build
python -m twine check --strict dist/*
```

The integration tests start a local Flink JVM and use a deterministic model; they
do not call an external model service. For an optional live check, configure `.env`
as described in the README and run `python examples/agent_job.py`.

Keep the version in `pyproject.toml` and `src/lg_flink_state_saver/__init__.py` in
sync, then run `uv lock` to update the project's version in `uv.lock`.
Use a clean `dist/` directory when preparing a later version so that old
artifacts cannot be uploaded accidentally.

## GitHub Actions Trusted Publishing

The repository is [Sud0x67/lg-flink-state-saver](https://github.com/Sud0x67/lg-flink-state-saver).
Configure Trusted Publishing once:

1. Sign in to PyPI and add a pending publisher on the account's
   [Publishing page](https://pypi.org/manage/account/publishing/).
2. Enter the project name `lg-flink-state-saver`, GitHub owner `Sud0x67`, repository
   `lg-flink-state-saver`, workflow filename `publish.yml`, and environment `pypi`.
3. Create a GitHub environment named `pypi` in this repository.

For each release, confirm that CI passes and the release versions match, then
create and push the version tag:

```bash
git tag v0.2.0
git push origin v0.2.0
```

`.github/workflows/publish.yml` checks the version tag, runs lint and tests,
builds and validates both distributions, and publishes them with OIDC.
A PyPI API token is not required for this workflow. The project name must be
available to the publishing account.

See [PyPI's first-project Trusted Publisher guide](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/).

## Manual upload

Configure Twine credentials locally through a keyring or environment variables.
Do not store tokens in the repository. For token authentication, use
`TWINE_USERNAME=__token__` and supply the token through `TWINE_PASSWORD`.

After validating the artifacts:

```bash
python -m twine upload dist/lg_flink_state_saver-0.2.0-py3-none-any.whl dist/lg_flink_state_saver-0.2.0.tar.gz
```

TestPyPI has separate credentials. To test an upload there, use
`python -m twine upload --repository testpypi` with the same explicit artifact paths.

## Verify the published package

In a fresh Python 3.11 environment:

```bash
pip install --index-url https://pypi.org/simple 'lg-flink-state-saver[flink,agent]==0.2.0'
python -c 'from lg_flink_state_saver import FlinkStateSaver; print(FlinkStateSaver)'
```

With Java available, run `examples/graph_job.py` from a checkout or the source
archive. Examples are included in the source archive, not in the wheel.

PyPI does not allow replacing uploaded files for an existing version. Do not use
`--skip-existing` to hide a partial upload failure. Publish a new version when
released code changes.
