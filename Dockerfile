# One static binary and the CA certificates it needs to reach TIDAL.
#
#   podman build -t tidal-caster .

FROM docker.io/library/rust:1-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends musl-tools ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-musl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
COPY tests/fixtures/ tests/fixtures/
RUN cargo test --locked --release --target x86_64-unknown-linux-musl \
    && cargo build --locked --release --target x86_64-unknown-linux-musl \
    && install -D -s target/x86_64-unknown-linux-musl/release/tidal-caster /out/tidal-caster \
    && ! ldd /out/tidal-caster 2>/dev/null | grep -q '=>'

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/tidal-caster /tidal-caster
USER 1000:1000
ENTRYPOINT ["/tidal-caster"]
