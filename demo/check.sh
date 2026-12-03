set -eu
mode=${1:-all}
case "$mode" in
    all|basic|failover|monitor) ;;
    *) echo "bash demo/check.sh [all|basic|failover|monitor]" >&2; exit 2 ;;
esac
cd "$(dirname "$0")/.."
if docker compose version >/dev/null 2>&1; then
    dc() { docker compose "$@"; }
else
    dc() { docker-compose "$@"; }
fi
warehouse="DEMO-$(date +%s)-$$"
node_stopped=0
consumer_stopped=0
restore() {
    if [ "$node_stopped" = 1 ]; then dc start cassandra-2; fi
    if [ "$consumer_stopped" = 1 ]; then dc start consumer; fi
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
phase() { dc exec -T wms python -m demo.check "$1" "$warehouse"; }
ring() {
    for ((i=0; i<90; i++)); do
        if status=$(dc exec -T cassandra-1 nodetool status) &&
           echo "$status" | awk -v n="$1" '$1=="UN" {up++} $1=="DN" {down++} END {exit !(up==n && up+down==3)}'; then
            echo "$status"
            return
        fi
        sleep 2
    done
    echo "Кольцо не перешло в ожидаемое состояние" >&2
    return 1
}
dc up -d --build
phase ready
echo "Склад $warehouse"
if [ "$mode" = basic ] || [ "$mode" = all ]; then phase basic; fi
if [ "$mode" = failover ] || [ "$mode" = all ]; then
    ring 3
    phase before-stop
    node_stopped=1
    dc stop cassandra-2
    ring 2
    phase one-down
    dc start cassandra-2
    ring 3
    phase restored
    node_stopped=0
fi
if [ "$mode" = monitor ] || [ "$mode" = all ]; then
    consumer_stopped=1
    dc stop consumer
    phase backlog
    dc start consumer
    phase ready
    phase drained
    consumer_stopped=0
fi
echo "Все проверки режима $mode пройдены"
