# Show this help list
help:
    @echo 'If you are new here, run `just get-started` to init a development env.'
    @echo 'See https://docs.bytewax.io/stable/guide/contributing/local-development.html for a more detailed tutorial.'
    @just --list

# Init a development env
get-started:
    @echo 'Checking that you have `uv` installed'
    @echo 'If you need it, I recommend installing `pipx` from https://pipx.pypa.io/stable/ then `pipx install uv`'
    uv --version
    @echo 'Checking that you have Python 3.13 installed'
    @echo 'If you need it, I recommend installing `pyenv` from https://github.com/pyenv/pyenv then `pyenv install 3.13`'
    @echo 'You also might need to activate the global shim with `pyenv global system 3.13`'
    python3.13 --version
    @echo 'Creating the development virtual env in `venvs/dev/`'
    mkdir -p venvs
    test -d venvs/dev/ || uv venv -p 3.13 venvs/dev/
    @echo 'Installing all the tools and dependencies'
    just venv-sync dev
    @echo 'Checking that you have `cbfmt` installed'
    command -v cbfmt >/dev/null || cargo install cbfmt
    @echo 'Ensuring Git pre-commit hooks are installed'
    venvs/dev/bin/pre-commit install
    @echo 'All done!'
    @echo 'Each time before you do any work in this repo you should run `. venvs/dev/bin/activate`'
    @echo 'Once the `dev` venv is activated, run:'
    @echo
    @echo '`just develop` to re-build Bytewax and install it in the venv'
    @echo '`just py-test` to run the Python test suite'
    @echo '`just lint` to lint the source code'
    @echo '`just --list` to show more advanced recipes'

# Assert we are in a venv.
_assert-venv:
    #!/usr/bin/env python
    import sys
    p = sys.prefix
    if not (p.endswith("venvs/dev") or p.endswith("venv")):
        print("You must activate the `dev` venv with `. venvs/dev/bin/activate` before running this command", file=sys.stderr)
        sys.exit(1)

# Re-build the Rust portion of the library and install it
develop: _assert-venv && stubgen
    @# You never need to run with `-E` / `--extras`; the `dev` and test
    @# virtualenvs already have the optional dependencies pinned.
    maturin develop

# Build a release abi3 wheel (one wheel covers Python 3.10+) and put it in `dist/`
build: _assert-venv
    RUSTFLAGS="-C force-frame-pointers=yes" maturin build --release -o dist/

# Re-generate stub file of PyO3 parts of the library; automatically runs as part of `just develop`
stubgen: _assert-venv
    python stubgen.py bytewax._bytewax -o pysrc/bytewax/_bytewax.pyi
    ruff format pysrc/bytewax/_bytewax.pyi

# Format a Python file; automatically run via pre-commit
fmt-py *files: _assert-venv
    ruff format {{files}}

# Format code blocks in a Markdown file; automatically run via pre-commit
fmt-md *files: _assert-venv
    cbfmt -w {{files}}

# Lint the code in the repo; runs in CI
lint: _assert-venv
    vermin --config-file vermin-lib.ini pysrc/ pytests/ examples/
    vermin --config-file vermin-dev.ini docs/ *.py
    ruff check pysrc/ pytests/ docs/ examples/ *.py
    mypy -p bytewax
    mypy pytests/ docs/ examples/ *.py
    cargo clippy

# Manually check that all pre-commit hooks pass; runs in CI
lint-pc: _assert-venv
    pre-commit run --all-files --show-diff-on-failure

# Run the Rust tests; runs in CI
test-rs:
    cargo test --no-default-features

# Run the Rust tests with line-level coverage via cargo-llvm-cov.
# NOTE: this only measures code reached by Rust-side unit tests.
# Most of the Rust code in this crate is exercised through Python
# (via pyo3), and that path isn't captured here. See
# `docs/decisions/0001-abi3-wheels.md` for the broader test-coverage
# discussion.
test-rs-cov:
    cargo llvm-cov --no-default-features --html
    @echo "HTML report: target/llvm-cov/html/index.html"

pytests := 'pytests/'

# Run the Python tests; runs in CI
test-py tests=pytests: _assert-venv
    pytest --benchmark-skip {{tests}}

# Run the Python tests with coverage; produces a terminal summary and
# an HTML report at htmlcov/index.html
test-py-cov tests=pytests: _assert-venv
    pytest --benchmark-skip --cov --cov-report=term-missing --cov-report=html {{tests}}

# Run the Python benchmarks; runs in CI.
# CodSpeed `simulation` mode runs every test under cachegrind, which slows
# CPU-bound code by ~50–100×. Override the global 60s pytest-timeout to
# 10 minutes per benchmark — still catches runaway loops but accommodates
# instrumented runtime on 100k-item benchmarks.
# The simulator runs one thread at a time, so the multi-worker
# (`4thread`) benchmarks can take hours and don't show GIL contention.
# Run those locally: `pytest --benchmark-only -k 4thread pytests/`
test-benchmark:
    pytest --codspeed --timeout=600 -k "not 4thread" pytests/

# Test all code in the documentation; runs in CI
test-doc: _assert-venv
    cd docs/fixtures/ && sphinx-build -b doctest -E .. ../_build/

# Run all the checks that will be run in CI locally
ci-pre: lint test-py test-rs test-doc test-benchmark

# Start an auto-refreshing doc development server
doc-autobuild: _assert-venv
    sphinx-autobuild -T --ignore '**/.*' -E docs/ docs/_build/

# Build the docs into static HTML files in `docs/_build/`
doc-build: _assert-venv
    sphinx-build -T -b html -E docs/ docs/_build/

# Init the Read the Docs venv; only use if you are debugging RtD; use `just doc-autobuild` to write docs locally
venv-init-doc:
    mkdir -p venvs
    test -d venvs/doc/ || uv venv -p 3.13 venvs/doc/

# Init the CI Python build venv; only use if you are debugging CI build dependencies.
# CI builds against the abi3 floor (3.10) so build-time Python cfgs match the
# wheel's abi3 contract; older `lib-py3.X.txt` files are kept as a runtime-deps
# reference for packagers.
venv-init-build:
    mkdir -p venvs
    test -d venvs/build-py3.10/ || uv venv -p 3.10 venvs/build-py3.10/

# Sync the given venv; e.g. `dev` or `build-py3.10`
venv-sync venv:
    VIRTUAL_ENV={{justfile_directory()}}/venvs/{{venv}} uv pip sync --strict requirements/{{venv}}.txt

# Sync all venvs
venv-sync-all: (venv-sync "doc") (venv-sync "build-py3.10") (venv-sync "dev")

# Pin / compile all dependences for reproducible venvs; re-run this if you update any library deps or `.in` files
venv-compile-all:
    uv pip compile --generate-hashes -p 3.13 requirements/doc.in -o requirements/doc.txt

    uv pip compile --generate-hashes -p 3.10 --all-extras pyproject.toml -o requirements/lib-py3.10.txt
    uv pip compile --generate-hashes -p 3.11 --all-extras pyproject.toml -o requirements/lib-py3.11.txt
    uv pip compile --generate-hashes -p 3.12 --all-extras pyproject.toml -o requirements/lib-py3.12.txt
    uv pip compile --generate-hashes -p 3.13 --all-extras pyproject.toml -o requirements/lib-py3.13.txt

    # 3.10 build env is what CI uses for shipped wheels (abi3 floor).
    # 3.13 build env is used by `benches.yml` only (benchmarks run on the
    # latest Python; the wheel never leaves that pipeline).
    uv pip compile --generate-hashes -p 3.10 requirements/build.in requirements/lib-py3.10.txt -o requirements/build-py3.10.txt
    uv pip compile --generate-hashes -p 3.13 requirements/build.in requirements/lib-py3.13.txt -o requirements/build-py3.13.txt

    uv pip compile --generate-hashes -p 3.13 requirements/dev.in requirements/lib-py3.13.txt -o requirements/dev.txt
