# Working on kiqme

Start with [the project handoff](docs/handoff.md) and [the command list](docs/commands.md).
Check `git status --short` before editing. The original scaffold may still be
untracked. Preserve existing work.

kiqme is a Rust server implementing the Redis behavior Sidekiq needs.
Use the sibling `../sidekiq` checkout as reference material. Keep changes
in kiqme. The local `sidekiq-commands.log` is an optional Redis MONITOR
capture. Keep it out of Git and avoid printing raw job payloads.

- Check command forms in the Ruby call sites and the capture. Test observable
  wire behavior, including RESP2/3 differences and errors.
- Keep the codec independent of Tokio. Keep database locks out of async waits.
- Run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test --all-targets`. The loopback test and Ruby smoke test are separate.
- Update docs/commands.md when command support changes. Update docs/handoff.md when
  a milestone, design decision or known limitation changes.

The handoff's next steps are suggestions. Follow the current request.
