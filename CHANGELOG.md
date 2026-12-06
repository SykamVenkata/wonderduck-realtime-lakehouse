# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/). Versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]
### Added
- Engineering foundation: pre-commit (ruff, gitleaks), pinned tooling, task runners, editor and line ending config
- CI: lint, unit and contract tests, end to end smoke test
- Architecture docs (C4), ADRs 0001 to 0005, runbook, contributing and security guides
- Issue and pull request templates, CODEOWNERS, Dependabot

## [0.1.0] - 2026-12-06
### Added
- WonderDuck simulator emitting native `robot.state` frames
- Edge publisher with envelope v1 and store and forward
- MQTT to Kafka bridge
- Spark Structured Streaming medallion pipeline with normalizer, quality flags, deduplication, health aggregates and alerts
- Data contract and roadmap
