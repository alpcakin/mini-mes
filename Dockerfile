# One image for all programs. Choose the program with the APP build argument:
#   docker build --build-arg APP=processor -t mini-mes/processor .
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG APP
RUN test -n "$APP" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/$APP

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
# A number, so that Kubernetes can check runAsNonRoot. 65532 is "nonroot".
USER 65532:65532
ENTRYPOINT ["/app"]
