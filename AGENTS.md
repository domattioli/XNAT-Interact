# AGENTS.md

## Project

XNAT-Interact de-identifies surgical fluoroscopic images and uploads or downloads
them from the University of Iowa RPACS XNAT server. `main.py` is the interactive
command-line interface. The repository also contains Streamlit interfaces,
installer code, and backend data-processing services.

Python 3.11 or newer is required. This repository is not a pip-installable
package.

Setup, test commands, and the repository layout are in `CONTRIBUTING.md`. The data, identity, metadata, and XNAT contracts are in `docs/DATA_MODEL.md`, `docs/METADATA.md`, and `docs/XNAT_MODEL.md`.

## Project rules

- Never put protected health information (PHI) in this repository, tests,
  logs, telemetry, or error messages. Use only generators from
  `tests/synthetic_data.py` for patient-like test data.
- The default test suite must run offline without an XNAT server or virtual
  private network (VPN). Keep server access behind the gateway seam and use
  `tests/fakes/fake_xnat.py` in tests.
- Never pass credentials in command arguments or store them in configuration.
  Prompt for credentials at runtime. Do not log them.
- Configure non-secret connection values with `XNAT_SERVER_URL` and
  `XNAT_PROJECT_NAME`. Do not hardcode a server URL or project name.
- Fail softly for foreseeable errors. Do not show users a raw traceback. Give
  them a useful next step.
- Preserve the identity, de-identification, duplicate-detection, quarantine,
  and metadata contracts in `docs/DATA_MODEL.md` and `docs/METADATA.md`.

## Governance

This repository is a downstream consumer of `domattioli/DomI`; universal rules live in DomI `.claude/policies/`. Model tiers and dispatch: see agents-inc. The project constitution is DomI `specs/consumers/XNAT-Interact/memory/constitution.md`. Spec Kit artifacts live in a local `specs/` during a build and move to DomI `specs/consumers/XNAT-Interact/specs/` at the end.
