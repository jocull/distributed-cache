#!/bin/sh
# Regenerates the test-only TLS material in this directory (EC P-256, valid 100 years).
set -e
cd "$(dirname "$0")"
mkca() {
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$1-key.pem" -out "$1.pem" \
    -days 36500 -subj "/CN=$2" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
}
mkleaf() {
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$1-key.tmp" -out "$1.csr" -subj "/CN=$1"
  printf "subjectAltName=DNS:localhost,DNS:%s,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\nbasicConstraints=CA:FALSE\n" "$1" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA "$2.pem" -CAkey "$2-key.pem" -CAcreateserial -out "$1.pem" -days 36500 -extfile "$1.ext"
  openssl pkcs8 -topk8 -nocrypt -in "$1-key.tmp" -out "$1-key.pem"
  rm "$1-key.tmp" "$1.csr" "$1.ext"
}
mkca ca "raftcache test cluster CA"
mkca rogue-ca "some other CA"
for n in n1 n2 n3 n4 n5 client; do mkleaf "$n" ca; done
mkleaf rogue rogue-ca
rm -f ./*.srl ca-key.pem rogue-ca-key.pem
