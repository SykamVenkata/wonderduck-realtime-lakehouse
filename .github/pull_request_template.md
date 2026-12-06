## What

<!-- One or two sentences: what changes and why. Link the issue: Closes #123 -->

## How it was tested

- [ ] `.\tasks.ps1 test` passes
- [ ] `.\tasks.ps1 lint` passes
- [ ] Local stack run (`up`, then `inspect` shows data in Gold) if pipeline code changed

## Checklist

- [ ] Docs updated (README, data contract, runbook or an ADR) if behaviour or schema changed
- [ ] No secrets, keys or connection strings in the diff
- [ ] Data contract changes are additive, or the envelope version is bumped
