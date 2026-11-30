Test-only TLS material. Never use outside tests: the private keys are public.

- `ca.pem`: the test cluster's CA (its key was deleted after signing).
- `n1`, `n2`, `n3`, `client`: certificates signed by `ca.pem`, valid for `localhost` and `127.0.0.1`, for both server and client authentication, with PKCS#8 keys.
- `rogue.pem`: signed by `rogue-ca.pem`, an unrelated CA, to show that mutual TLS rejects it.

All expire in 100 years. Copied from raftcache-transport, where `generate.sh` regenerates them.
