# kiqme @TAG@

From the extracted directory, run `./kiqme` for an in-memory server on
`127.0.0.1:6380`. Jobs disappear when the process exits. Stop with Ctrl-C.

For persistence, start with a writable data path instead. Keep both
`kiqme.redb` and `kiqme.redb.ingress` together across restarts and upgrades.
Move the data outside the release directory before replacing it.

```sh
./kiqme --data ./kiqme.redb
```

To customize settings, copy `kiqme.toml.example` to `kiqme.toml`, uncomment
the options you need and validate before starting. Set the data path in
the config for persistence. Keep the default loopback binding for local use.

```sh
./kiqme --config kiqme.toml --check-config
./kiqme --config kiqme.toml
```

In your application, set the same URL for clients and workers.

```sh
export REDIS_URL=redis://127.0.0.1:6380/0
bundle exec sidekiq
```

See the [operations guide](https://github.com/ehedberg/kiqme/blob/@TAG@/docs/operations.md)
for authentication, storage and recovery.
