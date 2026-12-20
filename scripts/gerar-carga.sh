#!/usr/bin/env bash
# Uso: scripts/gerar-carga.sh [quantidade]   (cada pessoa gera 2 eventos: cadastro e alteração)
source "$(dirname "$0")/comum.sh"
n=${1:-10}
for i in $(seq 1 "$n"); do
  id=$(criar_pessoa "Carga $i")
  alterar_pessoa "$id" "Carga $i alterada"
done
ok "$n pessoas criadas e alteradas ($((n * 2)) eventos)"
