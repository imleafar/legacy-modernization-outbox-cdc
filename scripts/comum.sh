# Funções compartilhadas. Uso: source "$(dirname "$0")/comum.sh"
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

API=http://localhost:8081
CONNECT=http://localhost:8083
TOPICO=outbox.event.Pessoa
BROKER=localhost:19092   # visto de dentro do container do Kafka

# Avisa o painel visual em que passo estamos. Se ele estiver desligado, nada muda.
painel() {
  jq -nc --arg n "$1" --arg t "$2" '{nivel:$n, texto:$t}' |
    curl -s -m 1 -H 'Content-Type: application/json' --data-binary @- http://localhost:8084/api/passos >/dev/null 2>&1 || true
}

titulo() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; painel titulo "$*"; }
ok()     { printf '\033[1;32m[OK] %s\033[0m\n' "$*"; painel ok "$*"; }
falha()  { printf '\033[1;31m[FALHA] %s\033[0m\n' "$*"; painel falha "$*"; exit 1; }

# Limpeza do cenário: redefina ao_sair() em vez de usar "trap ... EXIT".
ao_sair() { :; }
finalizar() { local rc=$?; ao_sair || true; painel fim "$rc"; exit "$rc"; }
case "$(basename "$0")" in
  cenario-*) painel cenario "$(basename "$0" .sh)"; trap finalizar EXIT ;;
esac

# SQL: sql <database> <comando>
sql() { docker compose exec -T postgres psql -U postgres -d "$1" -Atqc "$2"; }

kafka() { local cmd=$1; shift; docker compose exec -T kafka "/opt/kafka/bin/$cmd.sh" --bootstrap-server "$BROKER" "$@"; }

# Total de mensagens já gravadas em um tópico (soma dos offsets finais).
total_mensagens() { kafka kafka-get-offsets --topic "$1" | awk -F: '{s+=$3} END {print s+0}'; }

# esperar <segundos> <descrição> <comando...>: repete até o comando ter sucesso.
esperar() {
  local limite=$((SECONDS + $1)) desc=$2; shift 2
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < limite)) || falha "tempo esgotado: $desc"
    sleep 1
  done
  ok "$desc"
}

# --- API do produtor ---------------------------------------------------------
http() { curl -sS -H 'Content-Type: application/json' "$@"; }
cpf_novo() { printf '%05d%06d' $((RANDOM % 100000)) $((RANDOM * RANDOM % 1000000)); }

# criar_pessoa <nome> → imprime o id
criar_pessoa() {
  http --fail-with-body "$API/pessoas" \
    -d "{\"cpf\":\"$(cpf_novo)\",\"nome\":\"$1\",\"email\":\"teste@exemplo.com\",\"telefone\":\"11 99999-0000\"}" | jq -r .id
}
alterar_pessoa() { http --fail-with-body -X PUT "$API/pessoas/$1" -d "{\"nome\":\"$2\",\"email\":\"novo@exemplo.com\"}" >/dev/null; }
remover_pessoa() { http --fail-with-body -X DELETE "$API/pessoas/$1"; }

# --- Esperas -----------------------------------------------------------------
topico_com() { [ "$(total_mensagens "$TOPICO")" -ge "$1" ]; }

# Lag zero em todas as partições. "-" = partição ainda sem offset confirmado (só vale se vazia).
sem_lag() {
  kafka kafka-consumer-groups --describe --group cadastro-consumer 2>/dev/null |
    awk -v t="$TOPICO" '$2==t {n++; if ($6!="0" && !($6=="-" && $5=="0")) ruim=1} END {exit (n==0 || ruim)}'
}

# esperar_chegada <total esperado no tópico>: publicado no Kafka E consumido.
esperar_chegada() {
  esperar 60 "tópico $TOPICO com pelo menos $1 mensagens" topico_com "$1"
  esperar 60 "consumidor sem atraso (lag 0)" sem_lag
}

participante() { sql cadastro_db "select nome_normalizado || ' / ' || contato from participante where pessoa_origem_id='$1'"; }
processados()  { sql cadastro_db "select count(*) from eventos_processados"; }
logs_consumidor() { docker compose logs --no-log-prefix --since "$1" cadastro-consumer | grep -E 'RECEBIDA|PROCESSADA|DUPLICADA|FALHA  |DLT  ' | sed -E 's/^.* : //' || true; }
agora() { date -u +%Y-%m-%dT%H:%M:%SZ; }
igual() { [ "$2" = "$3" ] && ok "$1 ($2)" || falha "$1: esperado '$3', obtido '$2'"; }
