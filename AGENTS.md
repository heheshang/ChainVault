## Learned User Preferences

- Writes in Chinese and expects autonomous continuation: after "继续" keep working through the remaining tasks without asking for confirmation.
- Prefers wiring unused code into real flows over deleting it when dead code is found; delete only code that is unrelated to the main path.
- For README diagrams, prefers Mermaid styled like ProcessOn whiteboards (classDef colors) with accompanying text/step descriptions.

## Learned Workspace Facts

- ChainVault is a Go project with module path `github.com/kiven/chain/vault`.
- Code is organized under `internal/` by domain (indexer, monitor, alert, wallet, risk, store, chain/eth, evm, audit, config, httpserver) with binaries in `cmd/` (indexer, monitor, walletd).
