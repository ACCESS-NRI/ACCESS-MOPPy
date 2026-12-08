# Installation

ACCESS-MOPPy supports **Python 3.11–3.15** (`>=3.11,<3.16`).

## On NCI Gadi (recommended for ACCESS users)

The `conda/analysis3` environment maintained by ACCESS-NRI already includes
`access_moppy` and its dependencies:

```bash
module use /g/data/xp65/public/modules
module load conda/analysis3
```

All command-line tools (`moppy-cmorise`, `moppy-tui`, `moppy-qc`, …) are
available immediately after loading the module. You will need membership of
the relevant NCI projects to read model archives (e.g. `p73`) and the
`xp65` project for the module itself.

## From PyPI

```bash
pip install access_moppy
```

## From conda

```bash
conda install -c accessnri access-moppy
```

## From source

The controlled vocabularies under `src/access_moppy/vocabularies/` are pulled
in as git submodules. Clone with `--recurse-submodules` (or run
`git submodule update --init --recursive` in an existing clone) before
installing, otherwise the CMOR tables/CVs will be missing and imports will
fail with an error like `No module named 'access_moppy.vocabularies.CMIP6_CVs'`.
This only affects source installs — PyPI and conda packages already bundle
this data.

```bash
git clone --recurse-submodules https://github.com/ACCESS-NRI/ACCESS-MOPPy.git
cd ACCESS-MOPPy
pip install .
```

For development, the repository uses [pixi](https://pixi.sh) to manage
environments:

```bash
pixi install          # create the default environment
pixi run pytest       # run the test suite
pixi run docs-build   # build this documentation
```

CI tests each supported Python version in a separate environment. To reproduce
the smoke and unit tests for a specific version locally:

```bash
pixi run -e test-py314 pytest tests/test_smoke.py tests/unit
pixi run -e test-py315 pytest tests/test_smoke.py tests/unit
```

The `test-py311`, `test-py312`, and `test-py313` environments cover the earlier
supported versions. Add `tests/integration` to run the integration suite;
tests that need unavailable model archives are skipped.

## Optional extras

| Extra | Installs | Needed for |
|---|---|---|
| `access_moppy[tui]` | `rich` | `moppy-tui` terminal dashboard |
| `access_moppy[atmos-tools]` | `f90nml` | `moppy-calc-ab-coeffts` legacy utility |
| `access_moppy[esmval]` | ESMValCore integration deps | `moppy-esmval-prepare` / `moppy-esmval-run` |
| `access_moppy[docs]` | Sphinx toolchain | building the documentation |
| `access_moppy[test]` | pytest and friends | running the test suite |

The Streamlit web dashboard (`moppy-dashboard`) additionally requires
`streamlit`:

```bash
pip install streamlit
```

## Personal metadata setup

The first time the default `personal` publication profile writes output, it
prompts for your name, email, organisation, and ORCID, and stores them in
`~/.moppy/user.yml`. Official ACCESS Consortium publication uses
`publication_profile="access-consortium"` and does not request personal
metadata. See {doc}`/reference/configuration`.

## Verifying the installation

```bash
moppy-example-config        # prints the bundled example batch config
python -c "import access_moppy; print(access_moppy.__version__)"
```
