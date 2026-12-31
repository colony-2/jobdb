# Owning-cell configuration adapter fixture

The fixture uses exported JobDB APIs only. It issues native job and task leases
and obtains tokens from real tenant and project HTTP lease routes, using default
and custom consumer server options. It inspects raw configuration responses
without linking the Client SDK.

Run from the Server checkout:

```sh
bash scripts/verify-owning-cell.sh integration /path/to/evidence
bash scripts/verify-owning-cell.sh race /path/to/evidence
```

The integration runner executes the fixture explicitly because `./...` excludes
`testdata`. It checks exact named run and pass events for the core and fixture
cases. No scratch module or replacement is needed. The old combined-module
runner and its linked identity probe are preserved at baseline `2375e8c9`.
This runner does not verify Client decoding or published-module identity.
