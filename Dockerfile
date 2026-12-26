# Stage 1 compiles the program; the Go toolchain is only needed here.
FROM golang:1.27-alpine AS build
WORKDIR /src
# Copying go.mod first lets Docker reuse the downloaded libraries when only our
# own code has changed.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# CGO_ENABLED=0 makes a self-contained binary that needs no system libraries.
RUN CGO_ENABLED=0 go build -o /jobqueue ./cmd/jobqueue

# Stage 2 is the small image that actually runs.
FROM alpine:3.22
COPY --from=build /jobqueue /usr/local/bin/jobqueue
USER nobody
ENTRYPOINT ["jobqueue"]
CMD ["worker"]
