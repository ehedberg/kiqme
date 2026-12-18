# Run against a disposable local kiqme instance with the adjacent Sidekiq checkout.
# This exercises the global schedule set and flushes the server's script cache.
require "sidekiq"
require "sidekiq/fetch"
require "sidekiq/scheduled"
require "securerandom"
require "digest/sha1"

class SmokeJob
  include Sidekiq::Job
end

config = Sidekiq.default_configuration
config.redis = {url: ENV.fetch("REDIS_URL", "redis://127.0.0.1:6380/0")}
queue = "kiqme-smoke-#{SecureRandom.hex(8)}"
capsule = config.default_capsule
capsule.queues = [queue]
fetcher = Sidekiq::BasicFetch.new(capsule)
enqueuer = Sidekiq::Scheduled::Enq.new(config)
script = Sidekiq::Scheduled::Enq::LUA_ZPOPBYSCORE
fixture = File.binread(File.join(__dir__, "../scripts/sidekiq_zpopbyscore.lua"))
abort "Sidekiq scheduler script has changed" unless script == fixture
sha = Digest::SHA1.hexdigest(script)
scheduled_members = []

check_fetch = lambda do |jid, argument|
  work = fetcher.retrieve_work
  abort "No job returned" unless work && work.queue_name == queue
  payload = Sidekiq.load_json(work.job)
  abort "Unexpected job" unless jid && payload["jid"] == jid && payload["args"] == [argument]
  puts "Fetched #{argument} job #{jid} from #{queue}"
end

# Schedule through the real client, then advance only this job's score to avoid
# sleeps or changing the Ruby clock. Keep its exact payload for cleanup.
schedule = lambda do |argument, due|
  jid = SmokeJob.set(queue: queue).perform_at(Time.now.to_f + 3600, argument)
  config.redis do |conn|
    member = conn.call("ZRANGE", "schedule", 0, -1).find { |json| Sidekiq.load_json(json)["jid"] == jid }
    abort "Scheduled job missing" unless member
    scheduled_members << member
    conn.call("ZADD", "schedule", Time.now.to_f - 1, member) if due
  end
  jid
end

begin
  jid = SmokeJob.set(queue: queue).perform_async("immediate")
  check_fetch.call(jid, "immediate")

  future_jid = schedule.call("future", false)
  jid = schedule.call("scheduled", true)
  enqueuer.enqueue_jobs(["schedule"])
  check_fetch.call(jid, "scheduled")
  config.redis do |conn|
    abort "Wrong scheduler SHA1 or missing cache entry" unless conn.call("SCRIPT", "EXISTS", sha) == [1]
    conn.call("SCRIPT", "FLUSH")
    abort "Script cache did not flush" unless conn.call("SCRIPT", "EXISTS", sha) == [0]
  end

  # Reuse the enqueuer, which still holds the old SHA. Its EVALSHA must receive
  # NOSCRIPT, reload the script and retry before this job can be promoted.
  jid = schedule.call("recovered", true)
  enqueuer.enqueue_jobs(["schedule"])
  check_fetch.call(jid, "recovered")
  config.redis do |conn|
    abort "Script was not reloaded" unless conn.call("SCRIPT", "EXISTS", sha) == [1]
    remaining = conn.call("ZRANGE", "schedule", 0, -1).map { |json| Sidekiq.load_json(json)["jid"] }
    abort "Future job was consumed" unless remaining.include?(future_jid)
    abort "Unexpected queued job" unless conn.call("LLEN", "queue:#{queue}") == 0
  end
  puts "Scheduled promotion and NOSCRIPT recovery verified; future job stayed scheduled"
ensure
  config.redis do |conn|
    conn.call("ZREM", "schedule", *scheduled_members) unless scheduled_members.empty?
    conn.call("DEL", "queue:#{queue}")
    conn.call("SREM", "queues", queue)
  end
end
