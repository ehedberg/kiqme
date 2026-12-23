# Exercise the published Sidekiq client and worker against a forwarded Service.
require "sidekiq"
require "timeout"
require "socket"

class ChartJob
  include Sidekiq::Job
  RESULTS = Queue.new

  def perform(value)
    RESULTS << value
  end
end

options = {host: "127.0.0.1", port: Integer(ENV.fetch("LOCAL_PORT")), password: ENV.fetch("KIQME_PASSWORD")}
Socket.tcp(options[:host], options[:port], connect_timeout: 5) do |socket|
  socket.write("*2\r\n$4\r\nLLEN\r\n$13\r\nqueue:default\r\n")
  response = Timeout.timeout(5) { socket.gets }
  abort "expected NOAUTH" unless response&.start_with?("-NOAUTH")
end

Sidekiq.configure_client { |config| config.redis = options }
case ARGV.shift
when "enqueue"
  abort "job rejected" unless ChartJob.perform_async(ARGV.fetch(0))
when "work"
  worker = Sidekiq.configure_embed do |config|
    config.redis = options
    config.concurrency = 1
  end
  worker.run
  begin
    received = Timeout.timeout(30) { ARGV.map { ChartJob::RESULTS.pop } }
    abort "lost or duplicated jobs" unless received.sort == ARGV.sort
  ensure
    worker.stop
  end
  abort "unexpected extra jobs" unless ChartJob::RESULTS.empty? &&
    Sidekiq.redis { |redis| redis.call("LLEN", "queue:default").zero? }
else
  abort "expected enqueue or work"
end
