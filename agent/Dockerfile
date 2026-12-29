# Static binary in an empty image. Build the binary alone with: docker build --target binary -o dist .
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked && mkdir -m 1777 /empty

FROM scratch AS binary
COPY --from=build /src/target/release/derbycdc /derbycdc

FROM scratch
COPY --from=build --chmod=1777 /empty /tmp
COPY --from=build /src/target/release/derbycdc /derbycdc
ENTRYPOINT ["/derbycdc"]
CMD ["run", "/etc/derbycdc.toml"]
