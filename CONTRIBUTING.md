# Contributing to `vesforge/outbox`

Thank you for contributing to `vesforge/outbox`.

## Module Architecture

- **Root module (`github.com/vesforge/outbox`)**: Must remain **zero external dependencies** (Go standard library only, `go 1.23+`). Covers `core/`, `store/postgres/`, `store/mysql/`, and `migrations/`.
- **Laravel Go sub-module (`laravel/`)**: Independent `go.mod` (`github.com/vesforge/outbox/laravel`) isolating `go.laravel.com` dependencies.
- **Broker drivers (`drivers/*`, planned)**: Each broker SDK lives in its own sub-module so consumers only download what they use.

## Local Development

Use a local Go workspace (gitignored) when working across the root module and `laravel/` or an external application:

```bash
go work init . ./laravel
```

Never commit `go.work` or `go.work.sum`.

## Verification

Before opening a pull request, run:

```bash
# Root module
go vet ./...
go test -race -v ./...

# Laravel Go sub-module
cd laravel
GOTOOLCHAIN=auto go vet ./...
GOTOOLCHAIN=auto go test -race -v ./...
```

## Pull Request Checklist

- Keep changes focused and minimal.
- Follow standard `gofmt` formatting and LF line endings (see `.editorconfig` / `.gitattributes`).
- Add or update unit tests for behavioral changes.
- Do not introduce external dependencies into the root `go.mod`.
- Update `CHANGELOG.md` under `## [Unreleased]` for user-facing changes.
- Use Conventional Commit messages (`feat:`, `fix:`, `docs:`, `chore:`, `ci:`).
