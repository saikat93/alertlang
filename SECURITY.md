# Reporting and deployment

Use GitHub private vulnerability reporting for sensitive findings when available. Otherwise contact the maintainer privately via the LinkedIn link on the GitHub profile. Please omit customer data, secrets and raw prompts from public issues.

Treat user text, model output and metric data as untrusted. Render previews and questions as plain text. The application must authenticate people and workers, derive scopes from trusted sessions, check per-metric and per-destination permissions, and isolate provider reads. Use only trusted Python callbacks, worker factories, model endpoints and databases. Keep database and API credentials outside source control.

The alpha has not had an independent security assessment. Use isolated test data and validate access decisions before deploying.
