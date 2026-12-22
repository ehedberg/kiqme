# Run from the project root after cargo build --release. See docs/promotion-benchmark.md.
require "socket"
require "tmpdir"
require "sidekiq/scheduled"

def clock
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

DUE = 100

def with_server(mode)
  Dir.mktmpdir("promotion-", File.expand_path("target")) do |dir|
    port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
    args = if mode.start_with?("redis")
      ["redis-server", "--bind", "127.0.0.1", "--port", port.to_s, "--dir", dir,
        "--save", "", "--appendonly", mode == "redis-aof" ? "yes" : "no",
        "--appendfsync", "always", "--auto-aof-rewrite-percentage", "0"]
    else
      cmd = [File.expand_path("target/release/kiqme"), "--bind", "127.0.0.1:#{port}"]
      cmd.concat(["--data", "#{dir}/data.redb"]) if mode == "kiqme-redb"
      cmd
    end
    pid = spawn(*args, chdir: dir, out: File::NULL)
    begin
      limit = clock + 10
      loop do
        raise "startup failed" if Process.waitpid(pid, Process::WNOHANG) || clock > limit
        begin
          TCPSocket.open("127.0.0.1", port, &:close)
          break
        rescue Errno::ECONNREFUSED
          sleep 0.02
        end
      end
      yield port
    ensure
      begin
        Process.kill("TERM", pid)
        Process.wait(pid)
      rescue Errno::ESRCH, Errno::ECHILD
      end
    end
  end
end

def trial(mode, key, size, repetition)
  with_server(mode) do |port|
    config = Sidekiq::Config.new
    config.logger.level = Logger::WARN
    config.redis = {url: "redis://127.0.0.1:#{port}/0"}
    enq = Sidekiq::Scheduled::Enq.new(config)
    config.redis do |conn|
      enq.enqueue_jobs([key])
      job = {"class" => "BenchmarkJob", "queue" => "bench", "retry" => true, "created_at" => 1700000000000}
      if key == "retry"
        job.merge!("retry_count" => 2, "failed_at" => 1700000001000, "retried_at" => 1700000002000,
          "error_class" => "RuntimeError", "error_message" => "Temporary failure")
      end
      size.times.each_slice(10_000) do |ids|
        pairs = ids.flat_map do |i|
          [(i < DUE ? 1700000000 : 4102444800) + i, Sidekiq.dump_json(job.merge("jid" => "%024x" % i, "args" => [i]))]
        end
        raise "seed failed" unless conn.call("ZADD", key, *pairs) == ids.size
      end
      start = clock
      enq.enqueue_jobs([key])
      elapsed = clock - start
      count = conn.call("LLEN", "queue:bench")
      raise "count mismatch" unless count == DUE && count + conn.call("ZCARD", key) == size
      (0...count).step(1000) do |offset|
        rows = conn.call("LRANGE", "queue:bench", offset, offset + 999)
        raise "missing jobs" unless rows.size == [1000, count - offset].min
        rows.each_with_index do |row, j|
          raise "wrong job" unless Sidekiq.load_json(row)["jid"] == "%024x" % (count - offset - j - 1)
        end
      end
      puts Sidekiq.dump_json(mode: mode, key: key, size: size, promoted: count,
        seconds: elapsed.round(6), jobs_per_second: (count / elapsed).round(2), repetition: repetition)
    end
  end
end

STDOUT.sync = true
if ARGV.empty?
  [1, 2, 3].product([1000, 10_000, 100_000], %w[schedule retry], %w[kiqme-memory redis-memory kiqme-redb redis-aof]).each do |rep, size, key, mode|
    abort "failed #{mode} #{key} #{size}" unless system(RbConfig.ruby, "-I../sidekiq/lib", __FILE__, mode, key, size.to_s, rep.to_s)
  end
else
  trial(ARGV.fetch(0), ARGV.fetch(1), Integer(ARGV.fetch(2)), Integer(ARGV.fetch(3)))
end
