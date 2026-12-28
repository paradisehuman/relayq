FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.buildVersion=${VERSION}" -o /relayq ./cmd/relayq

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /relayq /relayq
ENV RELAYQ_ADDR=:8080
EXPOSE 8080
ENTRYPOINT ["/relayq"]
