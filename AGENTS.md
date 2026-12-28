# AEGIS project instructions

- Work is limited to Milestone 0 until the project owner explicitly authorizes another milestone.
- Use the project guide for architecture and roadmap context. Use the owner's current request to determine authorized work.
- Preserve the supplied lab/iceberg_restore_probe.py byte for byte. Add regression checks outside that file. Investigate discrepancies before changing any expectation.
- Use the isolated Python environment and pinned dependencies. Keep execution local with synthetic data and temporary storage. M0 uses no cloud services, Docker, Kafka, Debezium, Flink, PostgreSQL, dashboard or frontend.
- Run the probe and tests using README.md before reporting a change. Record actual observations and environment differences in the persistent project documentation.
### Git author configuration

Use the repository owner's configured Git name and email for all commits. Do not add ChatGPT, Codex, OpenAI, or AI-generated Co-authored-by trailers.

Verify the configured Git identity before committing.

Never push to a remote repository without explicit authorization.
