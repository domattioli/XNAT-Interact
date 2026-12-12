# Contributing

## Setup and commands

Create an environment and install runtime and test dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
```

Run the offline test suite:

```bash
pytest
```

Run an interface from the repository root:

```bash
python main.py
streamlit run streamlit_app.py
streamlit run streamlit_guided.py
bash scripts/run_demo.sh --fake
```

The optional pixel de-identification lane has separate dependencies in
`requirements-pixeldeid.txt`. The canonical CI test lane is
`.github/workflows/ci-lite.yml`. It runs on Python 3.11.

## Layout

- `app/` contains the Streamlit application and guided interface.
- `src/` contains the command-line workflow, XNAT models, annotations, and
  backend services.
- `tests/` contains the offline suite, `FakeXNAT`, and synthetic fixtures.
- `tests/integration/xnat_local/` contains the local XNAT Docker environment.
- `installer/` contains launcher and platform build support.
- `data/device_profiles/` contains pixel de-identification device profiles.
- `docs/DATA_MODEL.md`, `docs/METADATA.md`, and `docs/XNAT_MODEL.md` define the
  data, identity, metadata, and XNAT contracts.
- `docs/OPS_CHECKLIST.md` records operator-only packaging and deployment work.
- Finished numbered implementation phases live in DomI
  `specs/consumers/XNAT-Interact/specs/`. New phases use a local `specs/` during
  the build and move to DomI at the end. Follow each phase's `spec.md`, `plan.md`, and `tasks.md` in that order. Complete tasks
  from top to bottom; `[P]` marks tasks that may run in parallel.
