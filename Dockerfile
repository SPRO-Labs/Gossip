FROM rust:1.90-bookworm@sha256:3914072ca0c3b8aad871db9169a651ccfce30cf58303e5d6f2db16d1d8a7e58f AS build
WORKDIR /work
COPY Cargo.toml Cargo.lock build.rs ./
COPY sdk/rust/Cargo.toml sdk/rust/Cargo.toml
COPY sdk/rust/src sdk/rust/src
COPY src src
COPY migrations migrations
RUN cargo build --locked --release --jobs 2 --bin gossipd

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY --from=build /work/target/release/gossipd /usr/local/bin/gossipd
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/gossipd"]
