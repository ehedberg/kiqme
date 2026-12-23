# Build with cargo build --example recovery_fixture, then run with ruby -I../sidekiq/lib.
require "sidekiq"
require "sidekiq/api"
require "sidekiq/web"
require "rack/mock"
require "rack/session/cookie"
require "tmpdir"
require "timeout"
require "rbconfig"

class RecoveryJob
  include Sidekiq::Job

  def perform(path, hold = false)
    File.open(path, "a") { |file| file.puts "started" }
    sleep 0.05 while hold && !File.exist?("#{path}.release")
    File.open(path, "a") { |file| file.puts "done" }
  end
end

return unless $PROGRAM_NAME == __FILE__

def wait_for(label, seconds = 35)
  Timeout.timeout(seconds, RuntimeError, "Timeout waiting for #{label}") do
    loop do
      result = yield
      return result if result
      sleep 0.1
    end
  end
end

def start_server(path, port = 0)
  server = IO.popen([File.expand_path("../target/debug/examples/recovery_fixture", __dir__), path, port.to_s], "r+")
  [server, Integer(server.gets)]
end

def publish(server)
  server.puts("publish")
  raise "Publication failed" unless server.gets&.strip == "ready"
end

def check_page(web, path)
  response = web.get(path)
  raise "Busy page returned #{response.status}" unless response.ok?
  response.body
end

def control(web, params)
  response = web.post("/busy", "HTTP_SEC_FETCH_SITE" => "same-origin", params: params)
  raise "Control returned #{response.status}" unless response.redirect?
  check_page(web, response["location"])
end

Dir.mktmpdir do |dir|
  db = "#{dir}/data"
  workers = []
  server = nil
  begin
    server, port = start_server(db)
    url = "redis://127.0.0.1:#{port}/0"
    Sidekiq.default_configuration.redis = {url: url}
    Sidekiq::Web.configure { |c| c.use Rack::Session::Cookie, secrets: SecureRandom.hex(64) }
    web = Rack::MockRequest.new(Sidekiq::Web.new)
    cli = File.expand_path("../../sidekiq", __dir__)
    start_worker = lambda do |name|
      pid = Process.spawn({"REDIS_URL" => url, "RUBY_DISABLE_WARMUP" => "1"},
        RbConfig.ruby, "-I#{cli}/lib", "#{cli}/bin/sidekiq", "-r", File.expand_path(__FILE__),
        "-c", "1", "-t", "5", out: "#{dir}/#{name}.log", err: [:child, :out])
      workers << pid
      wait_for("registration") { Sidekiq::ProcessSet.new(false).find { |p| p["pid"] == pid } }
    end
    publish(server)
    live = start_worker.call("live")
    first = "#{dir}/first"
    RecoveryJob.perform_async(first, true)
    wait_for("in-flight job") { File.exist?(first) }
    RecoveryJob.set(queue: "parked").perform_async("#{dir}/parked")
    RecoveryJob.perform_in(3600, "#{dir}/future")
    server.puts("sweep")
    raise "Summary checkpoint failed" unless server.gets&.strip == "saved"
    Process.kill("KILL", server.pid)
    server.close
    server, = start_server(db, port)
    raise unless Sidekiq.default_configuration.redis_info["loading"] == "1"
    cold = start_worker.call("cold")
    immediate, scheduled = ["immediate", "scheduled"].map { |key| "#{dir}/#{key}" }
    RecoveryJob.perform_async(immediate)
    RecoveryJob.perform_in(1, scheduled)
    wait_for("active work") { check_page(web, "/busy").include?("RecoveryJob") }
    summary = check_page(web, "/busy?only=jobs&count=1")
    %w[txtEnqueued txtScheduled].each do |id|
      raise "Wrong saved #{id}" unless summary.match?(/id="#{id}"[^>]*>1<\/span>/)
    end
    check_page(web, "/busy?only=processes")
    control(web, {"identity" => live.identity, "quiet" => "1"})
    wait_for("quiet heartbeat") { Sidekiq::ProcessSet[live.identity]&.stopping? }
    File.write("#{first}.release", "")
    wait_for("existing job completion") { File.read(first).include?("done") }
    control(web, {"identity" => live.identity, "stop" => "1"})
    _, status = wait_for("remote shutdown") { Process.waitpid2(live["pid"], Process::WNOHANG) }
    workers.delete(live["pid"])
    raise "live worker exited with #{status}" unless status.success?
    raise "premature delivery" if File.exist?(scheduled) || File.exist?(immediate)
    raise "cold worker missing" unless Sidekiq::ProcessSet[cold.identity]
    publish(server)
    wait_for("scheduled and immediate jobs") { [immediate, scheduled].all? { |p| File.exist?(p) && File.read(p).include?("done") } }
    raise "Unexpected queue totals" unless Sidekiq::Stats.new.enqueued == 1 && Sidekiq::Stats.new.scheduled_size == 1
    control(web, {"stop" => "1"})
    _, status = wait_for("bulk shutdown") { Process.waitpid2(cold["pid"], Process::WNOHANG) }
    workers.delete(cold["pid"])
    raise "cold worker exited with #{status}" unless status.success?
    [first, immediate, scheduled].each do |path|
      raise "Unexpected executions for #{File.basename(path)}" unless File.readlines(path, chomp: true) == %w[started done]
    end
    Dir["#{dir}/*.log"].each do |path|
      raise "recovery error in #{File.basename(path)}" if File.read(path).match?(/LOADING|ReadTimeout|heartbeat:|ERROR/)
    end
    puts "Verified live restart, cold boot, Busy controls, delayed fetch and scheduled promotion"
  ensure
    workers.each do |pid|
      Process.kill("KILL", pid)
      Process.wait(pid)
    rescue Errno::ESRCH, Errno::ECHILD
    end
    if server && !server.closed?
      Process.kill("KILL", server.pid)
      server.close
    end
  end
end
