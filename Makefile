# Godis 常用开发命令。
#
# 依赖：Go 1.18+（建议 1.21+）、bash、GNU coreutils。
#
#   make ci       一键跑完整校验（gofmt/build/vet/test/race/演练）
#   make test     只跑单元测试
#   make race     跑核心包的 -race 测试
#   make build    编译（不产出二进制）
#   make bin      编译到 bin/godis
#   make fmt      格式化所有自研 Go 代码
#   make e2e      用官方 go-redis 跑端到端兼容性测试
#   make drills   只跑混沌演练（需要先 make bin）
#
.PHONY: ci test race build bin fmt e2e drills vet

GO ?= go
BIN ?= bin/godis

ci:
	./scripts/ci.sh

test:
	$(GO) test ./...

race:
	$(GO) test -race ./lib/... ./datastruct/... ./cluster/... \
		./redis/client/... ./redis/protocol/... ./redis/parser/... ./redis/connection/...

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

bin:
	mkdir -p bin
	$(GO) build -o $(BIN) .

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './third_party/*' -not -path './.git/*')

e2e: bin
	GODIS_BIN=$(BIN) ./scripts/e2e.sh

drills: bin
	BIN=$(BIN) ./scripts/chaos-drills.sh
