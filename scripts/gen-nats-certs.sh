#!/usr/bin/env bash
# 生成 NATS 服务端 TLS 证书（CA + server），供本地 compose 与 k8s Secret 使用。
#
# 这是**开发/占位**证书：10 年有效期、明确写进 .gitignore，绝不能进镜像或仓库。
# 生产请用公司 CA 签发同名文件，或直接用 cert-manager 签发后挂进 Secret。
#
# SAN 覆盖了 compose 的 nats-1/2/3、宿主机 localhost 与 k8s 的
# nats-0.nats-headless（含 FQDN），所以同一份证书两边都能用。
set -euo pipefail
cd "$(dirname "$0")/.."

out="deploy/nats/certs"
mkdir -p "$out"

if [[ -f "$out/ca.pem" && -f "$out/server.pem" && -f "$out/server-key.pem" ]]; then
  echo "NATS 证书已存在，跳过生成：$out"
  exit 0
fi

san="DNS:localhost,DNS:nats,DNS:nats-1,DNS:nats-2,DNS:nats-3,DNS:nats-headless"
for i in 0 1 2; do
  san="${san},DNS:nats-${i}.nats-headless,DNS:nats-${i}.nats-headless.game-study.svc.cluster.local"
done
san="${san},IP:127.0.0.1"

(umask 077; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
  -out "$out/ca-key.pem")
openssl req -x509 -new -sha256 -days 3650 \
  -key "$out/ca-key.pem" -out "$out/ca.pem" \
  -subj "/CN=game-study-nats-ca" -addext "basicConstraints=critical,CA:TRUE"

(umask 077; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
  -out "$out/server-key.pem")
openssl req -new -sha256 \
  -key "$out/server-key.pem" -out "$out/server.csr" \
  -subj "/CN=nats"
openssl x509 -req -sha256 -days 3650 \
  -in "$out/server.csr" -CA "$out/ca.pem" -CAkey "$out/ca-key.pem" \
  -CAcreateserial -out "$out/server.pem" \
  -extfile <(printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=%s\n' "$san")

rm -f "$out/server.csr" "$out/ca.srl"
chmod 644 "$out/ca.pem" "$out/server.pem"
chmod 600 "$out/ca-key.pem" "$out/server-key.pem"
echo "NATS 证书已生成：$out（ca.pem / server.pem / server-key.pem）"
