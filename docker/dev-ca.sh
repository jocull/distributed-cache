#!/bin/sh
# Creates a development CA and a certificate for each node name given (default: n1 n2 n3 n4
# admin) in ./certs next to this script. Each certificate names its node (peers check that)
# and is valid for localhost and 127.0.0.1, for both server and client authentication. The
# "admin" certificate is for running the CLI from outside the cluster.
#
# Development only: the CA key stays in certs/ so more nodes can be added later. A real
# deployment issues certificates from its own CA.
set -e
cd "$(dirname "$0")"
mkdir -p certs
cd certs
[ $# -gt 0 ] || set -- n1 n2 n3 n4 admin
if [ ! -f ca-key.pem ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca-key.pem -out ca.pem \
    -days 3650 -subj "/CN=raftcache development CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
fi
for name in "$@"; do
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$name-key.tmp" -out "$name.csr" \
    -subj "/CN=$name" 2>/dev/null
  printf "subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\nbasicConstraints=CA:FALSE\n" \
    "$name" > "$name.ext"
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out "$name.pem" -days 825 \
    -extfile "$name.ext" 2>/dev/null
  openssl pkcs8 -topk8 -nocrypt -in "$name-key.tmp" -out "$name-key.pem"
  rm "$name-key.tmp" "$name.csr" "$name.ext"
  chmod 644 "$name.pem" "$name-key.pem"
done
rm -f ca.srl
echo "certificates for $* in $(pwd)"
