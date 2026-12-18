# Loaded by both the smoke-test client and an unmodified Sidekiq CLI process.
require "sidekiq"

class KiqmeWorkerSmokeJob
  include Sidekiq::Job

  def perform(result_key, value)
    Sidekiq.redis do |conn|
      conn.set(result_key, Sidekiq.dump_json("jid" => jid, "value" => value))
    end
  end
end
