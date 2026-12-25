# Kafka n APIs

- This is a hands-on Kafka and event-driven architecture project and a backend portfolio. Keep the event flow easy to follow.
- Communicate with the user in Portuguese. Write code and commit messages in English.
- Apply KISS and YAGNI. Work incrementally, preserve existing behavior, and add dependencies or services only for a demonstrated need.
- Keep specification-driven development proportional to the change. For small specs, keep scope, tasks and acceptance criteria together in `docs/specs/<number>-<slug>/spec.md`.
- Prefer isolated checks. Some `--test` commands still access Kafka, PostgreSQL, HTTP or SSH. Protect existing data, volumes and running services. Do not make changes on the Raspberry Pi without explicit authorization.
- Never commit or push without explicit user authorization.
