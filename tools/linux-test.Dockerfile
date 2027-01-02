# The images in which `make test-linux` (tools/run-changed.sh linux) runs the
# tests of the SDKs and adapters: one stage per language, each on the oldest
# version that CI tests, except that Rust is the one in rust-toolchain.toml.
# No stage holds a file of the repository.

ARG RUST
FROM rust:$RUST AS rust

FROM node:22 AS node
ARG PNPM
RUN npm install --global "pnpm@$PNPM"

FROM python:3.11 AS python
RUN pip install --no-cache-dir uv

# 17 compiles the code and runs the tests, 21 runs Gradle.
FROM amazoncorretto:17 AS java17
FROM amazoncorretto:21 AS java
RUN dnf install --assumeyes --quiet findutils git gzip perl-Fcntl perl-interpreter tar && dnf clean all
COPY --from=java17 /usr/lib/jvm/java-17-amazon-corretto /usr/lib/jvm/java-17-amazon-corretto

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS dotnet

FROM golang:1.26 AS go
