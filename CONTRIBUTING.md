# Contributing to spbcheck

Thanks for helping improve `spbcheck`.

## Local Setup and Checks

See [docs/development.md](docs/development.md) for the code map and how to add checks.

Before opening a pull request, run:

```sh
make check
```

If your change affects protobuf encoding, payloads, or Sparkplug session rules, also run the Eclipse Tahu cross-check (requires Docker):

```sh
make interop
```

## Pull Requests

- Use a [Conventional Commits](https://www.conventionalcommits.org/) PR title (e.g. `feat: ...`, `fix: ...`, `docs: ...`, `chore: ...`). PR titles become squash commit messages and are checked in CI.
- Keep PRs focused and include tests for new behaviour or bug fixes.
- All contributions are licensed under the project's [EPL-2.0](LICENSE) license.
