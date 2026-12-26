# Contributing to ABAXUS

Thank you for helping improve ABAXUS. This guide explains how to propose a change and what we need from you before we can merge it.

## Contributor License Agreement

Before we can merge your first pull request, you must sign the [Contributor License Agreement](CLA.md) (CLA).

1. Open your pull request.
2. The CLA bot comments on it with a link to the CLA and the exact sentence to post.
3. Post that sentence as a comment on the pull request.

You sign once. The signature covers all your future contributions.

**Why we ask:** the core of ABAXUS is open source under AGPL-3.0, and the maintainer also offers commercial licenses and a hosted version. The CLA gives the maintainer the right to include your contribution in both. You keep the copyright in your work.

**Our commitment:** section 9 of the CLA commits that every contribution merged into this repository stays publicly available under AGPL-3.0, or another open source license approved by the Open Source Initiative.

## Before you start

- **Bugs:** open an issue with steps to reproduce, the expected result, and the actual result.
- **Features and large changes:** open an issue first, so we can agree on the approach before you write code.
- **Security issues:** do not open a public issue. Report them privately through GitHub's "Report a vulnerability" button on the repository's Security tab.

## Development

You need Go 1.26 and Docker. The tests use Testcontainers to start PostgreSQL and Kafka.

```bash
go build ./...
go vet ./...
golangci-lint run
go test ./... -race
```

All four must pass before you open a pull request.

## Pull requests

- Keep each pull request to one change.
- Add or update tests for any change in behaviour.
- Update the [OpenAPI spec](api/openapi.yaml) whenever a route or payload changes. The spec is the source of truth for the generated SDKs.
- Write commit messages in the [Conventional Commits](https://www.conventionalcommits.org/) format, for example `fix: reject events with a future timestamp`.

## Trademarks

The AGPL-3.0 license covers the code, not the ABAXUS name or logo. See [TRADEMARKS.md](TRADEMARKS.md).
