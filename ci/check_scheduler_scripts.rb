# Fail explicitly when the selected Sidekiq checkout introduces an unknown Lua
# source. This check needs Sidekiq's gems but does not need a running server.
require "sidekiq/scheduled"
require "digest/sha1"

root = File.expand_path("..", __dir__)
fixtures = %w[sidekiq_zpopbyscore.lua sidekiq_zpopbyscore_legacy.lua]
source = Sidekiq::Scheduled::Enq::LUA_ZPOPBYSCORE
matched = fixtures.find { |name| File.binread(File.join(root, "scripts", name)) == source }
abort "Unsupported Sidekiq scheduler script (SHA1 #{Digest::SHA1.hexdigest(source)}); review the upstream change and add explicit support" unless matched
puts "Scheduler source matches #{matched} (SHA1 #{Digest::SHA1.hexdigest(source)})"
