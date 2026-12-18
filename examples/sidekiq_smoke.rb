# Run against a local kiqme instance with the adjacent Sidekiq checkout.
require "sidekiq"
require "sidekiq/fetch"
require "securerandom"

class SmokeJob
  include Sidekiq::Job
end

config = Sidekiq.default_configuration
config.redis = {url: "redis://127.0.0.1:6380/0"}
queue = "kiqme-smoke-#{SecureRandom.hex(8)}"
capsule = config.default_capsule
capsule.queues = [queue]
begin
  jid = SmokeJob.set(queue: queue).perform_async("hello")
  work = Sidekiq::BasicFetch.new(capsule).retrieve_work
  abort "No job returned" unless work && work.queue_name == queue
  payload = Sidekiq.load_json(work.job)
  abort "Unexpected job" unless jid && payload["jid"] == jid && payload["args"] == ["hello"]
  puts "Fetched #{jid} from #{queue}"
ensure
  config.redis do |conn|
    conn.call("DEL", "queue:#{queue}")
    conn.call("SREM", "queues", queue)
  end
end
