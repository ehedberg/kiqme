FROM rust:1.100.1-trixie@sha256:d8efef4176c256ac3b3a94cb964ce570e37906df5a818b4e8a0993a886b5932f AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY scripts ./scripts
RUN cargo build --release --locked --bin kiqme \
    && install -D -m 0755 target/release/kiqme /out/kiqme \
    && strip --strip-unneeded /out/kiqme \
    && install -d -m 0755 /out/data \
    && touch /out/data/.keep

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
LABEL org.opencontainers.image.source="https://github.com/ehedberg/kiqme"
COPY --from=build /out/kiqme /usr/local/bin/kiqme
COPY --from=build --chown=65532:65532 /out/data /data
COPY LICENSE /usr/share/doc/kiqme/LICENSE
WORKDIR /data
USER 65532:65532
EXPOSE 6380/tcp
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/kiqme"]
CMD ["--bind", "0.0.0.0:6380"]
