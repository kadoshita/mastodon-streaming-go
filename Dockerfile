FROM golang:1.27.5-trixie as builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY main.go ./
COPY server.go ./

RUN CGO_ENABLED=0 go build -o main .

FROM gcr.io/distroless/static-debian13

COPY --from=builder /app/main /

EXPOSE 4000

CMD ["/main"]
