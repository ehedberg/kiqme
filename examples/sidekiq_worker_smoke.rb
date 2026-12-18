# Run against a disposable kiqme process. Starts a real Sidekiq CLI worker,
# executes a Ruby job, checks server stats, then requests graceful shutdown.
require "sidekiq"
require "sidekiq/api"
require "securerandom"
require "tempfile"
require "rbconfig"
require_relative "sidekiq_worker_job"

url = ENV.fetch("REDIS_URL", "redis://127.0.0.1:6380/0")
Sidekiq.default_configuration.redis = {url: url}
queue = "kiqme-worker-smoke-#{SecureRandom.hex(8)}"
result_key = "#{queue}:result"
sidekiq_root = File.expand_path("../../sidekiq", __dir__)
log = Tempfile.create("kiqme-worker-smoke")
verified = false
pid = nil
status = nil
identity = nil

wait_for = lambda do |description, seconds, &check|
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  loop do
    value = check.call
    break value if value
    if pid && !status && (finished = Process.waitpid2(pid, Process::WNOHANG))
      status = finished.last
      raise "Worker exited before #{description} (#{status})"
    end
    raise "Timed out waiting for #{description}; worker log: #{log.path}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
    sleep 0.05
  end
end

begin
  info = Sidekiq.default_configuration.redis_info
  abort "Expected kiqme INFO" unless info["server_name"] == "kiqme" && info["maxmemory_policy"] == "noeviction"
  processed_before = Sidekiq.redis { |c| c.get("stat:processed").to_i }
  pid = Process.spawn({"REDIS_URL" => url, "RUBY_DISABLE_WARMUP" => "1"},
    RbConfig.ruby, "-I#{sidekiq_root}/lib", "#{sidekiq_root}/bin/sidekiq",
    "-r", File.expand_path("sidekiq_worker_job.rb", __dir__), "-q", queue, "-c", "1", "-t", "5",
    out: log.path, err: [:child, :out])
  process = wait_for.call("worker registration", 20) do
    Sidekiq::ProcessSet.new(false).find { |entry| entry["pid"] == pid }
  end
  identity = process.identity
  jid = KiqmeWorkerSmokeJob.set(queue: queue).perform_async(result_key, "executed")
  result = wait_for.call("job execution", 10) { Sidekiq.redis { |c| c.get(result_key) } }
  abort "Wrong execution result" unless Sidekiq.load_json(result) == {"jid" => jid, "value" => "executed"}
  Process.kill("TERM", pid)
  wait_for.call("graceful shutdown", 15) do
    finished = Process.waitpid2(pid, Process::WNOHANG)
    status = finished.last if finished
    status
  end
  abort "Worker shutdown failed" unless status.success?
  Sidekiq.redis do |conn|
    abort "Job was not acknowledged" unless conn.llen("queue:#{queue}") == 0
    abort "Processed stats were not flushed" unless conn.get("stat:processed").to_i == processed_before + 1
    abort "Worker registration not cleared" unless conn.sismember("processes", identity) == 0
  end
  verified = true
  puts "Executed #{jid} through Sidekiq CLI; acknowledged, flushed stats and shut down gracefully"
ensure
  if pid && !status
    begin
      Process.kill("KILL", pid)
      Process.wait(pid)
    rescue Errno::ESRCH, Errno::ECHILD
    end
  end
  Sidekiq.redis do |conn|
    conn.call("DEL", result_key, "queue:#{queue}")
    conn.srem("queues", queue)
    if identity
      conn.call("DEL", identity, "#{identity}:work", "#{identity}-signals")
      conn.srem("processes", identity)
    end
  end
  log.close
  if verified
    File.unlink(log.path)
  else
    warn "Worker diagnostic log retained at #{log.path}"
  end
end
