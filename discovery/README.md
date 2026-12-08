# ioBroker.discovery source

This directory keeps the CONEXA discovery module and its test together with the adapter source.

The files mirror the central `ioBroker/ioBroker.discovery` repository:

- `src/lib/adapters/conexa.ts` maps to the same path in `ioBroker.discovery`.
- `test/adapters/conexa.test.js` maps to the same path in `ioBroker.discovery`.

The central repository copy is required at runtime. Discovery does not load modules from adapter repositories. Keep both copies synchronized when submitting changes upstream.

The module probes `https://<ip>:443/smgw/m2m/` without credentials. It accepts a device only when the response has the CONEXA Digest realm and the TLS certificate subject identifies `OU=THE` and `O=SMGW`. The discovery dialog asks for the M2M username and password.

## Upstream testing and fork sync

The GitHub Actions workflow [`.github/workflows/discovery-sync.yml`](../.github/workflows/discovery-sync.yml) overlays only `discovery/src/` and `discovery/test/` onto the latest default branch of `ioBroker/ioBroker.discovery`, then runs its build, lint (when available), and tests. The README in this mirror is documentation only and is never copied upstream.

To enable automatic fork synchronization, configure the `DISCOVERY_FORK_TOKEN` repository secret with a Fine-Grained Personal Access Token named `iobroker-conexa-discovery-sync`, scoped to `ChristianPeymann/ioBroker.discovery` with **Contents: Read and write** permission (and optionally **Workflows: Read and write**). Push and manual-dispatch runs check the token against GitHub's API and report its expiration; they warn when 14 days or fewer remain.

After a successful upstream build, lint, and test run, eligible pushes to `main` and manual workflow dispatches update the fork's `master` branch to match upstream and update the dedicated `sync/conexa-detector` branch with the mirrored source and test. Pull requests run tests only and never push to the fork. Opening or updating pull requests to `ioBroker/ioBroker.discovery` remains a manual step.
