# One Verifier interface for downstream consumers

`dq-agent-rlvr` pins this repository by commit and uses it as the Verifier for its rewards, oracle and baselines. It imported private names (`_stub_proposal`, `_fingerprint_target_rows`), repeated the candidate-evaluation, compilation and plan-evaluation sequence in each reward, and snapshotted three module-level registries by hand. A rename or a fourth registry here would break it silently at the next re-pin. `airflow_dq_agent.verifier` is now the supported interface for code outside this repository: `verify_proposal` returns a `Verdict` without persisting anything, and the module exports what an adapter must reproduce (the target-set protocols, `fingerprint_target_rows`, the Stub Proposer and the registry lifecycle). Downstream code imports no underscore name and touches no module-level registry; contract models stay importable from `airflow_dq_agent.contracts` and `airflow_dq_agent.quality.registry`.

## Considered Options

- **GovernanceCatalog first (#110):** replace the module-level registries with an injected catalog, then expose the Verifier over it. Deferred: it is the larger change and `dq-agent-rlvr` v1 explicitly does not wait for it. `preserved_registry` and `clear_registry` give the same caller locality now and can be reimplemented over the catalog without changing callers.
- **Leave consumers reaching in:** no change here. Rejected because the pin then has to be re-validated against private code at every bump.

## Consequences

- Changing a name or behaviour exported from `airflow_dq_agent.verifier` is a breaking change for `dq-agent-rlvr`; record it in `CHANGELOG.md`.
- `verify_proposal` never catches errors from the registry, a target-set adapter or plan integrity. Callers decide how to fail closed.
