#!/usr/bin/env bash
# Start the whole system in one tmux session, in the right order.
#
#   ./run_tmux.sh            start (and attach)
#   ./run_tmux.sh --fresh    delete storage*.db first (empty DB)
#   ./run_tmux.sh stop       stop everything (Ctrl+C to each node, then close)
#
# Windows (switch with Ctrl-b n / Ctrl-b p, or Ctrl-b 0/1/2):
#   0 data     shared cache + 3 DB nodes
#   1 routing  2 gateways + 2 brokers
#   2 client   the CLI client
# In any pane: Ctrl+C stops that node, Enter starts it again.
# Output is also appended to logs/<name>.log.
#
# Needs etcd running at the address on line 1 of config/broker.conf
# (apt's etcd-server runs one on 127.0.0.1:2379), and a build (make).

set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SELF="$DIR/$(basename "${BASH_SOURCE[0]}")"
SESSION="${PUBSUB_SESSION:-pubsub}"
cd "$DIR"

# --- Inside a pane: run one node, and restart it on Enter ---
#   run_tmux.sh __node NAME [--no-log] CMD...
if [[ "${1:-}" == "__node" ]]; then
    name="$2"
    shift 2
    log=1
    if [[ "${1:-}" == "--no-log" ]]; then log=0; shift; fi
    # Ctrl+C goes to the node (it shuts down cleanly); this loop survives.
    trap 'true' INT
    while true; do
        echo "=== $name: $*"
        if ((log)); then
            # tee -i: ignore Ctrl+C, so the node can still log its shutdown
            stdbuf -oL -eL "$@" 2>&1 | tee -i -a "logs/$name.log" || true
        else
            "$@" || true
        fi
        echo "=== $name stopped. Press Enter to start it again."
        read -r || true
    done
fi

if [[ "${1:-}" == "stop" ]]; then
    if ! tmux has-session -t "$SESSION" 2>/dev/null; then
        echo "No '$SESSION' session running."
        exit 0
    fi
    # Ctrl+C first: brokers and DB nodes give up their etcd leases at once.
    # (The client waits for a line of input even after Ctrl+C: tell it to exit.)
    tmux list-panes -s -t "$SESSION" -F '#{pane_id} #{@name}' |
        while read -r pane name; do
            if [[ "$name" == client ]]; then
                tmux send-keys -t "$pane" C-u exit Enter
            else
                tmux send-keys -t "$pane" C-c
            fi
        done
    # Wait (up to 5 s) until every node has exited: each pane's loop has
    # no child process left once its node is down.
    panes=" $(tmux list-panes -s -t "$SESSION" -F '#{pane_pid}' | tr '\n' ' ')"
    for ((i = 0; i < 50; i++)); do
        busy=0
        for ppid in $(ps -e -o ppid=); do
            if [[ "$panes" == *" $ppid "* ]]; then busy=1; break; fi
        done
        ((busy)) || break
        sleep 0.1
    done
    tmux kill-session -t "$SESSION"
    echo "Stopped."
    exit 0
fi

if tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Session '$SESSION' is already running."
    echo "  attach: tmux attach -t $SESSION     stop: ./run_tmux.sh stop"
    exit 1
fi

for bin in cache_node disk_node gateway broker client; do
    if [[ ! -x "build/$bin/$bin" ]]; then
        echo "build/$bin/$bin not found: run 'make' first."
        exit 1
    fi
done

# etcd: same endpoint the brokers use (config/broker.conf, line 1)
ETCD="$(head -n1 config/broker.conf)"
if [[ "$ETCD" =~ ^http://([^:/]+):([0-9]+) ]]; then
    if ! (exec 3<>"/dev/tcp/${BASH_REMATCH[1]}/${BASH_REMATCH[2]}") 2>/dev/null; then
        echo "etcd is not reachable at $ETCD."
        echo "Start it (e.g. 'etcd --data-dir /tmp/pubsub-etcd') and try again."
        exit 1
    fi
fi

if [[ "${1:-}" == "--fresh" ]]; then
    rm -f storage*.db
    echo "Deleted storage*.db"
fi
mkdir -p logs

# Replace a pane's shell with a node (no typing into shells: a slow shell
# startup can eat keystrokes).
run() {  # pane name [--no-log] cmd...
    local pane="$1" name="$2"
    shift 2
    tmux set -p -t "$pane" @name "$name"
    rm -f "logs/$name.log"
    tmux respawn-pane -k -t "$pane" -c "$DIR" "$(printf '%q ' "$SELF" __node "$name" "$@")"
}

wait_for() {  # seconds pattern what files...
    local secs="$1" pat="$2" what="$3"
    shift 3
    for ((i = 0; i < secs * 10; i++)); do
        if grep -qsE -- "$pat" "$@"; then return 0; fi
        sleep 0.1
    done
    echo "  ...gave up waiting for $what (see logs/)."
    return 1
}

new_window() {  # name -> creates the window, prints its pane id
    if [[ "$1" == data ]]; then
        tmux new-session -d -s "$SESSION" -n data -c "$DIR" -x 220 -y 50 -P -F '#{pane_id}'
    else
        tmux new-window -t "$SESSION" -n "$1" -c "$DIR" -P -F '#{pane_id}'
    fi
}

split4() {  # first pane id -> creates 3 more, prints all 4 ids
    local a="$1" b c d
    b=$(tmux split-window -h -t "$a" -c "$DIR" -P -F '#{pane_id}')
    c=$(tmux split-window -v -t "$a" -c "$DIR" -P -F '#{pane_id}')
    d=$(tmux split-window -v -t "$b" -c "$DIR" -P -F '#{pane_id}')
    echo "$a $b $c $d"
}

# --- window 0: cache + DB nodes ---
read -r P_CACHE P_DB1 P_DB2 P_DB3 <<<"$(split4 "$(new_window data)")"
tmux set -t "$SESSION" pane-border-status top
tmux set -t "$SESSION" pane-border-format ' #{@name} '

echo "Starting the shared cache..."
run "$P_CACHE" cache ./build/cache_node/cache_node
wait_for 5 "Listening on" "the cache" logs/cache.log || true

echo "Starting 3 DB nodes (they elect a master)..."
run "$P_DB1" db1 ./build/disk_node/disk_node
run "$P_DB2" db2 ./build/disk_node/disk_node config/disk_node2.conf
run "$P_DB3" db3 ./build/disk_node/disk_node config/disk_node3.conf
if wait_for 15 "Serving as master" "a DB master" logs/db1.log logs/db2.log logs/db3.log; then
    echo "  master: $(grep -ls 'Serving as master' logs/db1.log logs/db2.log logs/db3.log | head -1 | sed 's#logs/##; s#\.log##')"
fi

# --- window 1: gateways + brokers ---
read -r P_GW1 P_GW2 P_B1 P_B2 <<<"$(split4 "$(new_window routing)")"
echo "Starting 2 gateways and 2 brokers..."
run "$P_GW1" gateway1 ./build/gateway/gateway
run "$P_GW2" gateway2 ./build/gateway/gateway config/gateway2.conf
wait_for 5 "Loop started" "the gateways" logs/gateway1.log || true
run "$P_B1" broker7001 ./build/broker/broker 7001
run "$P_B2" broker7002 ./build/broker/broker 7002
wait_for 10 "Broker 0 .*is ready" "broker 7001" logs/gateway1.log || true
wait_for 10 "Broker 1 .*is ready" "broker 7002" logs/gateway1.log || true

# --- window 2: client ---
P_CLIENT=$(new_window client)
run "$P_CLIENT" client --no-log ./build/client/client --state client.state
echo "Ready. Ctrl-b n / Ctrl-b p switches windows; './run_tmux.sh stop' stops everything."

if [[ -t 0 && -t 1 ]]; then
    if [[ -n "${TMUX:-}" ]]; then
        tmux switch-client -t "$SESSION:client"
    else
        tmux attach -t "$SESSION:client"
    fi
else
    echo "Attach with: tmux attach -t $SESSION"
fi
