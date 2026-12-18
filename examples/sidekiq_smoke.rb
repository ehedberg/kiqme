# Run against a disposable local kiqme instance with the adjacent Sidekiq checkout.
# This exercises the global schedule set and flushes the server's script cache.
require "sidekiq"
require "sidekiq/fetch"
require "sidekiq/scheduled"
require "sidekiq/api"
require "sidekiq/paginator"
require "sidekiq/launcher"
require "sidekiq/metrics/tracking"
require "sidekiq/metrics/query"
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
legacy_script = File.binread(File.join(__dir__, "../scripts/sidekiq_zpopbyscore_legacy.lua"))
legacy_sha = Digest::SHA1.hexdigest(legacy_script)
scheduled_members = []
metric_keys = []
metric_fields = []
histogram_keys = []
launcher = nil
worker_tid = "kiqme-smoke-thread"
stale_identity = "#{queue}:stale"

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
  config.redis do |conn|
    [[script, sha], [legacy_script, legacy_sha]].each do |source, digest|
      abort "Scheduler source/SHA1 mismatch" unless conn.call("SCRIPT", "LOAD", source) == digest
      key = "#{queue}:scheduler-version"
      conn.call("ZADD", key, 1, "due", 2, "future")
      abort "Scheduler version did not pop due job" unless conn.call("EVALSHA", digest, 1, key, 1) == "due"
      abort "Scheduler version consumed future job" unless conn.call("EVALSHA", digest, 1, key, 1).nil?
      conn.call("DEL", key)
    end
  end
  jid = SmokeJob.set(queue: queue).perform_async("immediate")
  check_fetch.call(jid, "immediate")

  future_jid = schedule.call("future", false)
  jid = schedule.call("scheduled", true)
  enqueuer.enqueue_jobs(["schedule"])
  check_fetch.call(jid, "scheduled")
  config.redis do |conn|
    abort "Wrong scheduler SHA1 or missing cache entry" unless conn.call("SCRIPT", "EXISTS", sha) == [1]
    conn.call("SCRIPT", "FLUSH")
    abort "Script cache did not flush" unless conn.call("SCRIPT", "EXISTS", sha, legacy_sha) == [0, 0]
  end

  # Reuse the enqueuer, which still holds the old SHA. Its EVALSHA must receive
  # NOSCRIPT, reload the script and retry before this job can be promoted.
  jid = schedule.call("recovered", true)
  enqueuer.enqueue_jobs(["schedule"])
  check_fetch.call(jid, "recovered")
  config.redis do |conn|
    abort "Script reload affected wrong version" unless conn.call("SCRIPT", "EXISTS", sha, legacy_sha) == [1, 0]
    remaining = conn.call("ZRANGE", "schedule", 0, -1).map { |json| Sidekiq.load_json(json)["jid"] }
    abort "Future job was consumed" unless remaining.include?(future_jid)
    abort "Unexpected queued job" unless conn.call("LLEN", "queue:#{queue}") == 0
  end
  puts "Scheduled promotion and NOSCRIPT recovery verified; future job stayed scheduled"

  paginator = Object.new.extend(Sidekiq::Paginator)
  _, total, items = paginator.page("schedule")
  abort "Transactional pagination failed" unless total >= 1 && items.any? { |member, score| Sidekiq.load_json(member)["jid"] == future_jid && score > Time.now.to_f }

  # Exercise Sidekiq's atomic range-read/removal path, then fetch that job.
  matches = Sidekiq::ScheduledSet.new.scan(future_jid, 1).to_a
  abort "Scheduled search failed" unless matches.size == 1 && matches.first.jid == future_jid && matches.first.score > Time.now.to_f
  entry = Sidekiq::ScheduledSet.new.find_job(future_jid)
  abort "Future job missing from API" unless entry
  original = entry.score
  later = Time.at(original + 1800)
  entry.reschedule(later)
  rescheduled = Sidekiq::ScheduledSet.new.find_job(future_jid)
  abort "Rescheduled job changed" unless rescheduled && rescheduled.jid == future_jid && rescheduled.args == ["future"] && (rescheduled.score - later.to_f).abs < 0.001
  abort "Reschedule duplicated job" unless Sidekiq::ScheduledSet.new.scan(future_jid).to_a.size == 1
  rescheduled.reschedule(Time.now - 1)
  enqueuer.enqueue_jobs(["schedule"])
  check_fetch.call(future_jid, "future")
  abort "Promoted job still scheduled" if Sidekiq::ScheduledSet.new.find_job(future_jid)
  puts "ZINCRBY verified: rescheduled later, moved due, promoted and fetched the same job"
  manual_jid = schedule.call("manual", false)
  Sidekiq::ScheduledSet.new.find_job(manual_jid).add_to_queue
  check_fetch.call(manual_jid, "manual")

  Sidekiq::DeadSet.new.kill(scheduled_members.first, notify_failure: false)
  config.redis do |conn|
    abort "Dead-job trim removed fresh job" unless conn.call("ZRANGE", "dead", 0, -1).include?(scheduled_members.first)
  end
  SmokeJob.set(queue: queue).perform_async("clear")
  Sidekiq::Queue.new(queue).clear
  config.redis do |conn|
    abort "Queue clear failed" unless conn.call("EXISTS", "queue:#{queue}") == 0 && conn.call("SISMEMBER", "queues", queue) == 0
  end
  puts "Transactions verified: pagination, scheduled removal, dead-job trim and queue clear"

  # Publish the real launcher's heartbeat without starting worker/poller threads.
  launcher = Sidekiq::Launcher.new(config, embedded: true)
  job = {"class" => "SmokeJob", "jid" => SecureRandom.hex(12), "args" => ["working"], "queue" => queue}
  Sidekiq::Processor::WORK_STATE.set(worker_tid, {queue: queue, payload: Sidekiq.dump_json(job), run_at: Time.now.to_i})
  launcher.heartbeat
  process = Sidekiq::ProcessSet[launcher.identity]
  abort "Process heartbeat missing" unless process && process.identity == launcher.identity && process["busy"] == 1
  config.redis do |conn|
    abort "Process heartbeat missing expiry" unless conn.call("PTTL", launcher.identity) > 0
    state = conn.hgetall("#{launcher.identity}:work")
    scanned = conn.hscan("#{launcher.identity}:work", count: 1).to_h
    abort "Hash enumeration changed worker state" unless scanned == state
    keys = conn.scan(match: "#{launcher.identity}*", type: "hash", count: 1).to_a.sort
    abort "Key enumeration failed" unless keys == [launcher.identity, "#{launcher.identity}:work"].sort
    abort "Worker heartbeat missing" unless state.keys == [worker_tid]
    work = Sidekiq::Work.new(launcher.identity, worker_tid, Sidekiq.load_json(state.fetch(worker_tid)))
    abort "Worker payload changed" unless work.queue == queue && work.job.jid == job["jid"] && work.job.args == ["working"]
    abort "Worker heartbeat missing expiry" unless conn.call("PTTL", "#{launcher.identity}:work") > 0
  end
  # Both APIs enumerate registrations with SSCAN before fetching hash fields.
  processes = Sidekiq::ProcessSet.new(false).to_a
  listed = processes.find { |entry| entry.identity == launcher.identity }
  abort "Process enumeration failed" unless listed && listed["busy"] == 1 && listed["concurrency"] == config.total_concurrency
  workers = Sidekiq::WorkSet.new
  entries = workers.to_a
  active = entries.find { |identity, tid, _| identity == launcher.identity && tid == worker_tid }
  abort "Worker enumeration failed" unless active && active.last.job.jid == job["jid"] && active.last.queue == queue
  abort "Worker count failed" unless workers.size == 1
  found = workers.find_work(job["jid"])
  abort "Worker lookup failed" unless found && found.thread_id == worker_tid

  config.redis do |conn|
    conn.sadd("processes", stale_identity)
    # Reset Sidekiq's cleanup throttle so this test also works on repeat runs.
    conn.call("DEL", "process_cleanup")
  end
  registry = Sidekiq::ProcessSet.new
  abort "Live process lost during cleanup" unless registry.any? { |entry| entry.identity == launcher.identity }
  config.redis do |conn|
    abort "Stale process not pruned" unless conn.sismember("processes", stale_identity) == 0
  end
  puts "SCAN/HSCAN/ZSCAN verified: key enumeration, worker hash pairs, scheduled search and JID lookup"
  puts "SSCAN verified: process/worker enumeration, worker lookup and stale-process cleanup"

  Sidekiq::Processor::WORK_STATE.delete(worker_tid)
  launcher.heartbeat
  process = Sidekiq::ProcessSet[launcher.identity]
  abort "Idle heartbeat incorrect" unless process && process["busy"] == 0
  config.redis do |conn|
    abort "Idle worker hash not removed" unless conn.call("EXISTS", "#{launcher.identity}:work") == 0
  end
  abort "Idle worker still enumerated" unless Sidekiq::WorkSet.new.to_a.empty? && Sidekiq::WorkSet.new.size == 0
  puts "Hashes verified: launcher heartbeat, process lookup, worker state and idle cleanup"

  metrics_now = Time.now.utc
  histogram = Sidekiq::Metrics::Histogram.new("#{queue}::Histogram")
  [5, 25, 300000].each { |ms| histogram.record_time(ms) }
  config.redis do |conn|
    key = histogram.persist(conn, metrics_now)
    histogram_keys << key
    buckets = histogram.fetch(conn, metrics_now)
    abort "Histogram buckets incorrect" unless buckets.size == 26 && buckets[0] == 1 && buckets[1] == 1 && buckets[24] == 1 && buckets.sum == 3
    histogram.record_time(5)
    histogram.persist(conn, metrics_now)
    abort "Histogram did not accumulate" unless histogram.fetch(conn, metrics_now)[0] == 2
    abort "Histogram missing expiry" unless conn.pttl(key) > 0
  end
  klass = "#{queue}::MetricsJob"
  metric_fields = ["#{klass}|p", "#{klass}|f", "#{klass}|ms"]
  nowshort = metrics_now.strftime("%y%m%d|%-H:%M")
  metric_keys = ["j|#{nowshort}", "j|#{nowshort[0..-2]}"]
  histogram_keys << "h|#{klass}-#{metrics_now.strftime("%-d-%-H:%-M")}"
  tracker = Sidekiq::Metrics::ExecutionTracker.new(config)
  2.times { tracker.track(queue, klass) {} }
  begin
    tracker.track(queue, klass) { raise "expected metrics smoke failure" }
  rescue RuntimeError => ex
    raise unless ex.message == "expected metrics smoke failure"
  end
  tracker.flush(metrics_now)
  result = Sidekiq::Metrics::Query.new(now: metrics_now).for_job(klass).job_results.fetch(klass)
  abort "Execution metrics incorrect" unless result.totals["p"] == 3 && result.totals["f"] == 1 && result.hist.values.flatten.sum == 2
  puts "BITFIELD metrics verified: histogram buckets, accumulation, expiry and execution/query counts"

ensure
  Sidekiq::Processor::WORK_STATE.delete(worker_tid)
  config.redis do |conn|
    histogram_keys.each { |key| conn.call("DEL", key) }
    metric_keys.each { |key| conn.call("HDEL", key, *metric_fields) }
    conn.srem("processes", stale_identity)
    if launcher
      conn.call("DEL", launcher.identity, "#{launcher.identity}:work", "#{launcher.identity}-signals")
      conn.call("SREM", "processes", launcher.identity)
    end
    unless scheduled_members.empty?
      conn.call("ZREM", "schedule", *scheduled_members)
      conn.call("ZREM", "dead", *scheduled_members)
    end
    conn.call("DEL", "queue:#{queue}", "#{queue}:scheduler-version")
    conn.call("SREM", "queues", queue)
  end
end
