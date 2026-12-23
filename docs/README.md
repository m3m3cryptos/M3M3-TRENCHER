# Documentation

Start with the [project overview](../README.md) and the [setup guide](../START.md). Some documents are in Spanish.

1. [Vision and roadmap](VISION_AND_ROADMAP.md): phases, exit criteria and order of work.
2. [Current state](CURRENT_STATE.md): what works, what is not validated yet.
3. [Architecture index](architecture/README.md): contracts of the engine, storage, replay and mobile API.
4. [Campaign reports](analysis/reports/README.md): results as they were obtained, including the bad ones.
5. [Product documents](product/README.md): dashboard and Android app.
6. `design/` and `research/`: design decisions, options considered and ideas not implemented.

## How to read them

- A document describing a component does not mean that the component is active or validated.
- Reports keep their original date and conclusions. Later work may have corrected them.
- Files cited inside reports (CSV, JSON, databases, logs) and some commits stay in the private development repository. Their names are kept as a reference, without a link.
- `<workdir>` and `<archive-root>` replace local folders.
- `CLAUDE.md` is the internal operating guide of the development repository and is not published. Its closing checklist is explained in the [campaign contract](architecture/V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md).

Development happens with AI assistants under human direction, so several documents mention Claude, Codex and ChatGPT. The owner decides phases, campaigns and releases.
