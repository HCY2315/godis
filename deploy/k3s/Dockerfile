# Godis 单节点镜像（多阶段构建，运行层无 shell、无 Go 工具链）
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /godis .

FROM scratch
COPY --from=build /godis /godis
COPY deploy/k3s/godis.conf /etc/godis/godis.conf
ENV CONFIG=/etc/godis/godis.conf
EXPOSE 6379 9100
ENTRYPOINT ["/godis"]
