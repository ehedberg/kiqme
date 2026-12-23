#!/usr/bin/env bash
# Requires a built kiqme and a bundled Sidekiq checkout at ../sidekiq.
# KIQME_CI_BINARY can select a saved release binary for branch comparisons.
# Owns a disposable server and never connects to a user's Redis instance.
set -euo pipefail

project_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_root"
export BUNDLE_GEMFILE="$project_root/../sidekiq/Gemfile"
port=${KIQME_CI_PORT:-6380}
export REDIS_URL="redis://127.0.0.1:$port/0"
logs="$project_root/target/ci-logs"
mkdir -p "$logs/tmp"
export TMPDIR="$logs/tmp"

bundle exec ruby -I../sidekiq/lib ci/check_scheduler_scripts.rb
# Refuse an occupied port rather than touching an existing Redis/kiqme process.
bundle exec ruby -rsocket - "$port" <<'RUBY'
port = Integer(ARGV.fetch(0))
abort "Invalid KIQME_CI_PORT" unless (1..65535).cover?(port)
TCPServer.open("127.0.0.1", port, &:close)
RUBY
server_args=(--bind "127.0.0.1:$port")
case "${KIQME_CI_STORAGE:-memory}" in
  memory) ;;
  persistent)
    data_dir=$(mktemp -d "$logs/tmp/persistence.XXXXXX")
    server_args+=(--data "$data_dir/store.redb")
    ;;
  *) echo "Invalid KIQME_CI_STORAGE" >&2; exit 1 ;;
esac
"${KIQME_CI_BINARY:-./target/debug/kiqme}" "${server_args[@]}" > "$logs/kiqme.log" 2>&1 &
server_pid=$!
cleanup() {
  kill "$server_pid" 2>/dev/null || true
  wait "$server_pid" 2>/dev/null || true
}
trap cleanup EXIT

# Require a successful PING, and check the process too so an occupied port
# cannot silently send the tests to some other server.
bundle exec ruby -rsocket -rtimeout - "$server_pid" "$port" <<'RUBY'
pid = Integer(ARGV.fetch(0))
port = Integer(ARGV.fetch(1))
deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
loop do
  begin
    Process.kill(0, pid)
    Timeout.timeout(1) do
      TCPSocket.open("127.0.0.1", port) do |socket|
        socket.write("*1\r\n$4\r\nPING\r\n")
        abort "Unexpected kiqme readiness response" unless socket.gets == "+PONG\r\n"
      end
    end
    break
  rescue Errno::ECONNREFUSED, Timeout::Error
    abort "Timed out starting kiqme; see target/ci-logs/kiqme.log" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
    sleep 0.05
  end
end
RUBY
kill -0 "$server_pid"

summarize() {
  bundle exec ruby - "$1" <<'RUBY'
lines = File.readlines(ARGV.fetch(0))
puts lines.grep(/^(Fetched |Executed |.*verified|Run options:|Finished in |\d+ runs,)/)
# Keep raw job payloads out of the CI console. Full transcripts are retained as
# failure artifacts, including diagnostic worker logs in TMPDIR.
lines.each_with_index do |line, i|
  puts "#{line.strip} #{lines[i + 1]&.strip}" if line.match?(/^\s*\d+\) (?:Error|Failure):/)
end
RUBY
}
run_logged() {
  local name=$1
  shift
  local log="$logs/$name.log"
  if "$@" > "$log" 2>&1; then
    summarize "$log"
  else
    local status=$?
    summarize "$log"
    echo "$name failed (exit $status); see $log" >&2
    return "$status"
  fi
}

run_logged ruby-smoke bundle exec ruby -I../sidekiq/lib examples/sidekiq_smoke.rb
run_logged worker-smoke bundle exec ruby -I../sidekiq/lib examples/sidekiq_worker_smoke.rb
if [[ ${KIQME_CI_STORAGE:-memory} == persistent ]]; then
  run_logged recovery-smoke bundle exec ruby -I../sidekiq/lib examples/sidekiq_recovery_smoke.rb
fi
(
  cd ../sidekiq
  run_logged sidekiq-tests bundle exec rake test
)
