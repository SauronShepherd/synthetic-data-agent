# SDA-15 security audit

## Verified controls

- Runtime entrypoints validate qualified identifiers and quote SQL identifiers.
- Semantic publication and query paths reject source, truth-ledger, and secret-like views.
- Queries require an approved registry row for the exact `run_id` and view.
- Publication records fingerprints, approval evidence, provenance, and version.
- Answers are aggregate-only and are persisted with a fingerprint.
- Production bundles run as a service principal; operators have `CAN_RUN` and observers have `CAN_VIEW`.
- The isolated `sda15` target is separate from production schemas and Lakebase state.

## Important boundary

The `sda15` development target grants the current developer `CAN_MANAGE` so the isolated bundle can be deployed. This is not a least-privilege production posture and must not be used as evidence for production authorization.

The Genie Space itself is a Databricks resource. A principal with direct permission on that space can call the Genie Conversation API without going through the Synthetic Data Agent client. Natural-language instructions in the Space cannot prevent that. Effective enforcement therefore requires Unity Catalog grants on the approved views and Databricks Genie permissions that exclude untrusted consumers. The client and Spark contract protect the governed integration path; they cannot revoke a user's independent Genie permission.

## Evidence and limitations

The existing Space `01f1fd2c115610c78bfeaec15645ebb5` was inspected with `profile sda`. A direct conversation was successfully started, proving that the workspace identity has access. A non-admin restricted identity was not available in the isolated workspace, so an effective-denial test for that identity remains an administrative prerequisite. No real user grants were changed.
