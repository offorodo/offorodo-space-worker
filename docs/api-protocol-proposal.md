# Worker protocol

The `proposed-v0` proposal that lived here is retired. The worker speaks **protocol 1**.

The authoritative contract is `contract/openapi.json` in
[offorodo-space-api](https://github.com/offorodo/offorodo-space-api), explained in its
`contract/README.md` and `docs/worker-protocol.md`. `tests/contract/` holds a copy of the spec and
fixtures; copy both again whenever the contract changes. The API does not implement the worker
routes yet, so the tests here are mock tests.
