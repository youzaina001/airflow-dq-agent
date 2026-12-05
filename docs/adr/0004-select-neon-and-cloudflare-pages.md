# Select Neon and Cloudflare Pages

The original decision was agreed on 3 October 2026. Issues #117 and #119 cite the draft path `docs/adr/0002-select-neon-and-cloudflare-pages.md`. This record uses the next available ADR number.

Use Neon for the project's hosted PostgreSQL deployment and Cloudflare Pages for a public landing page and documentation, automatically updated when commits reach the existing `master` branch. Keeping the current default branch avoids a branch migration. This retains PostgreSQL as the database interface while giving the project a public documentation site independent of its running workflows.

The first release provides a public landing page and documentation with a reproducible walkthrough: reviewers run the CLI and, for the Airflow journey, Airflow locally against a synthetic warehouse in Neon. Airflow's interface and scheduler run locally; a hosted Airflow service is outside this release. This demonstrates the existing governed workflow while avoiding an always-running Airflow deployment and its access management. Airflow's separate metadata database remains local.

Each reader creates and owns the Neon database used by their walkthrough. Guided setup provisions the synthetic data and the existing restricted read, audit, and apply roles in that database. This makes the public walkthrough reproducible without requesting a maintainer-provisioned database or sharing database credentials between readers. Readers control their own database lifecycle and usage.

Guided setup is a local command documented on the Cloudflare Pages site. The reader creates a Neon project on the free plan and does not add a payment method, so a quota breach suspends the project instead of charging them. Free-plan compute scales to zero after 5 minutes and cannot be disabled. The reader runs the command with that project's connection string. The command wraps the existing schema install, synthetic warehouse seed, and restricted-login provisioning. The connection string and the generated role passwords stay on the reader's machine. A SQL script for the Neon SQL editor was rejected because it would drift from that provisioning code. The command itself is not written yet, and it has not been run against Neon.

The decisions above were agreed on 2026-10-03. This decision does not claim a deployment exists.

## Implementation record

The guided setup and static pages shipped in PRs #122 and #123. On 5 December 2026, the owner connected Cloudflare Pages to `master` with `site` as the output directory. The first production deployment served commit `1708c89`. The reader provides the Neon project used in the walkthrough. [Published walkthrough](https://airflow-dq-agent.pages.dev/walkthrough)
