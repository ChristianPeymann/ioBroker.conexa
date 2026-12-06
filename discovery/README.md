# ioBroker.discovery source

This directory keeps the CONEXA discovery module and its test together with the adapter source.

The files mirror the central `ioBroker/ioBroker.discovery` repository:

- `src/lib/adapters/conexa.ts` maps to the same path in `ioBroker.discovery`.
- `test/adapters/conexa.test.js` maps to the same path in `ioBroker.discovery`.

The central repository copy is required at runtime. Discovery does not load modules from adapter repositories. Keep both copies synchronized when submitting changes upstream.

The module probes `https://<ip>:443/smgw/m2m/` without credentials. It accepts a device only when the response has the CONEXA Digest realm and the TLS certificate subject identifies `OU=THE` and `O=SMGW`. The discovery dialog asks for the M2M username and password.
