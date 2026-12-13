# XNAT-Interact Constitution

**Version**: 1.0.0 | **Ratified**: 2026-12-12 | **Last Amended**: 2026-12-12 | **Status**: Ratified

## Purpose

XNAT-Interact de-identifies surgical fluoroscopic images and uploads or downloads them from the University of Iowa RPACS XNAT server. This constitution is derived from `AGENTS.md`, `CONTRIBUTING.md` and the CI workflows. `AGENTS.md` names a DomI-side constitution at `specs/consumers/XNAT-Interact/memory/constitution.md`; this file is the in-repo copy that `/speckit-*` phases read.

## Core Principles

### I. No PHI in the repository

Protected health information MUST NOT appear in the repository, tests, logs, telemetry or error messages. Patient-like test data MUST come from the generators in `tests/synthetic_data.py`.

Rationale: the data are surgical images tied to patients.

### II. Tests run offline

The default test suite MUST run without an XNAT server or VPN. Server access MUST stay behind the gateway seam, and tests MUST use `tests/fakes/fake_xnat.py`. `pytest` MUST pass in `.github/workflows/ci-lite.yml`, the canonical CI lane (Python 3.11).

Rationale: contributors and CI cannot reach the server.

### III. Credentials are never stored

Credentials MUST NOT be passed in command arguments or stored in configuration. They MUST be prompted for at runtime and MUST NOT be logged. Non-secret connection values MUST come from `XNAT_SERVER_URL` and `XNAT_PROJECT_NAME`; a server URL or project name MUST NOT be hardcoded.

Rationale: arguments and config files leak into shell history and commits.

### IV. Contracts are preserved

The identity, de-identification, duplicate-detection, quarantine and metadata contracts in `docs/DATA_MODEL.md` and `docs/METADATA.md` MUST be preserved. A change to them MUST update those documents in the same pull request. The XNAT contract is in `docs/XNAT_MODEL.md`.

Rationale: uploaded data outlive any one code version and must stay consistent.

### V. Fail softly

Foreseeable errors MUST NOT show users a raw traceback. Messages MUST give a useful next step (for example, contacting the Data Librarian for an SSL certificate error).

Rationale: users are clinical staff, not developers.

## Governance

- **Authority**: this constitution guides `/speckit-*` phases. `AGENTS.md` and DomI policies win on conflict.
- **Amendment**: by pull request that updates the version and the Last Amended date.
- **Versioning**: MAJOR when a principle is removed or redefined, MINOR when one is added, PATCH for wording.
- **Compliance**: each plan lists every principle as pass, not applicable, or violated with a written justification.
