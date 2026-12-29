# Task Forest development

This repository owns the standalone Skill and its bundled runtime.
Develop and validate here; manage workspace task data through the CLI.

- Keep the installable Skill self-contained under skills/task-forest.
- Preserve user authorization and workspace-specific acceptance rules.
- Keep provider and model policy in workspace configuration.
- Preserve execution identity, first failures, claim epochs, and original receipts.
- Test this checkout with isolated registry and resource state.
- On Windows, inspect shared capacity and run heavy commands through the
  existing resource runner or the registered queue when one applies.
- Run tools/validate.py and relevant tests after runtime changes.
  Distribution changes require install/update and archive checks.
- Keep databases, secrets, task data, virtual environments, and runtime
  artifacts out of Git. Preserve the MIT notice in distributions.
- Report concrete changes and observed results in the user's language.
