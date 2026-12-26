# Publishing Python distributions

Before publishing from a new repository or environment, the owner must create the `pypi` GitHub environment
(and configure any desired protection rules), and register a pending Trusted
Publisher on PyPI for project `benchbox-datagen`: owner `BenchBox-dev`,
repository `benchbox-datagen`, workflow filename `wheels.yml`, environment
`pypi`. No PyPI API token is used. Once configured, a `vX.Y.Z` tag push runs
the wheel and sdist tests before publishing those same artifacts. The publish
job also checks the tag, package metadata, complete artifact set, and the
included `THIRD_PARTY_LICENSES` notice. Prerelease tags such as `vX.Y.Zrc1`
also publish to PyPI; configure the environment accordingly before tagging.

A patch release must not change or remove a released output case (see
[Output contracts](validation-and-goldens.md#output-contracts)).

[`wheels.yml`](../.github/workflows/wheels.yml) builds CPython 3.11+ (`abi3`) wheels
for macOS arm64 and x86_64, Linux glibc and musl (both x86_64 and aarch64),
and Windows x86_64 and arm64. Pull requests and pushes to `main` build Linux
and Windows wheels. Verify Apple Silicon changes locally with the
[development checks](../CONTRIBUTING.md#development). Release tags also build
and test both macOS wheels before publishing. Manual checks of a published
version cover all eight targets. The workflow builds and installs the sdist separately. The
TPC-DI golden check runs at SF 3, 5, 10 and 100 on the built Linux x86_64 glibc
wheel. The publish job requires the build, sdist, output-contract guard, and
TPC-DI golden jobs to pass, then downloads this run's artifacts and validates
and stages them with [the release validator](../tools/validate_release_artifacts.py).

Use `python3 tools/output_contracts.py --check` before building. On an environment
with the built wheel installed, run the same guards as the workflow:

```bash
python3 tools/output_contracts.py --check-patch
python3 tools/output_contracts.py --check-append-only
python3 tools/output_contracts.py --check-released
```

After publication, install the published wheel and [record its manifests](validation-and-goldens.md#output-contracts).

Then record scale evidence in the BenchBox repository. `pip` gives BenchBox
users the new version at once, and without evidence BenchBox skips its row-count
checks at larger scales. The person who pushed the release tag does this:

1. Dispatch BenchBox's `datagen-contract.yml` workflow with the new version.
2. After it passes, follow "scale evidence" in BenchBox's
   `docs/internal/release-guide.md` and open a pull request there.

The PyPI project description comes from [README.md](../README.md) via
[pyproject.toml](../pyproject.toml); keep package-facing information there.
