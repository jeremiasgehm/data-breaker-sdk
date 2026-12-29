# Data Circuit Breaker SDK (Go) 🛡️

[![Go Version](https://img.shields.io/badge/go-1.26+-00ADD8?style=for-the-badge&logo=go)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](LICENSE)
[![CI](https://github.com/jeremiasgehm/data-breaker-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/jeremiasgehm/data-breaker-sdk/actions/workflows/ci.yml)

SDK em Go que implementa o padrão **Circuit Breaker** projetado especificamente para pipelines de **Engenharia de Dados** — combinando resiliência de rede, **Data Quality Gate**, contingência com **Stale Data + Freshness/TTL**, estado distribuído via **Redis (Lua CAS)** e observabilidade nativa com **OpenTelemetry**, **Prometheus** e `log/slog`.

---

## 🚀 Principais Recursos

- **Core Zero-Dependências & Type-Safe (`Generics`):** o pacote [`breaker`](breaker) usa apenas a biblioteca padrão do Go com `DataBreaker[T any]`, eliminando *type assertions* manuais.
- **Máquina de Estados Atômica & Anti-Thundering Herd:** transições atômicas (`CLOSED` → `OPEN` → `HALF-OPEN`) com controle de sondas concorrentes (`HalfOpenMaxRequests`) e limiar de recuperação (`HalfOpenSuccessThreshold`).
- **Sliding Windows & Classificação de Erros:** suporte a falhas consecutivas (`WindowTypeConsecutive`), janela deslizante por contagem (`WindowTypeCount`) e por tempo (`WindowTypeTime`), além de `ShouldTrip(err)` (timeouts contam como falha; cancelamentos de cliente `context.Canceled` não derrubam o circuito por padrão) e *panic recovery* automático.
- **Data Quality Gate (`Validator`):** detecta **falhas silenciosas** (ex.: API retorna `200 OK` com dataset vazio ou schema quebrado), interrompe o circuito e impede que dados corrompidos sobrescrevam o cache bom.
- **Stale-Data Cache com Freshness/TTL (`CacheStore[T]`):** salva automaticamente respostas válidas (`MemoryCache`, `FileCache` com escrita atômica via temp+rename, ou `RedisCache`) e retorna `Result[T]` com metadados (`Source`, `IsStale`, `CachedAt`, `Age`, `OriginErr`) respeitando `MaxStaleness`.
- **Distribuído (Kubernetes-ready):** adaptador [`adapters/redis`](adapters/redis) com scripts Lua CAS atômicos para compartilhar estado e cache entre múltiplos pods.
- **Observabilidade Cloud-Native:** `State.String()`, `SlogObserver` (`log/slog`), `MetricsObserver` (contadores *lock-free* + exposição em formato Prometheus) e adaptador [`adapters/otel`](adapters/otel) (métricas e *span events* OpenTelemetry).

---

## 📦 Instalação

```bash
go get github.com/jeremiasgehm/data-breaker-sdk
```

---

## 🏗️ Arquitetura

```text
data-breaker-sdk/
├── breaker/            # Core 100% stdlib: DataBreaker[T], Sliding Windows, CacheStore[T], Slog & Metrics Observers
├── adapters/
│   ├── redis/          # Storage distribuído (Lua CAS) + RedisCache[T] via go-redis/v9
│   └── otel/           # Observer OpenTelemetry (metrics + trace span annotations)
└── examples/           # Exemplo executável de pipeline de dados com Data Quality Gate e Prometheus
```

---

## 💻 Exemplos de Uso

### 1. Pipeline com Data Quality Gate, Stale Cache (TTL) e Observabilidade

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

type NPSBatch struct {
	Score   int    `json:"score"`
	Records int    `json:"records"`
	Status  string `json:"status"`
}

func main() {
	ctx := context.Background()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	metrics := breaker.NewMetricsObserver("nps-ingestion")

	db := breaker.MustNew(breaker.Config[NPSBatch]{
		Name:                     "nps-ingestion",
		MaxFailures:              3,
		RecoveryTimeout:          30 * time.Second,
		HalfOpenMaxRequests:      1,
		HalfOpenSuccessThreshold: 2,
		ActionTimeout:            5 * time.Second,
		Cache:                    breaker.NewFileCache[NPSBatch]("/tmp/nps-cache"),
		MaxStaleness:             15 * time.Minute,
		Observer:                 breaker.NewMultiObserver(breaker.NewSlogObserver(logger), metrics),
		Validator: func(_ context.Context, b NPSBatch) error {
			if b.Records <= 0 {
				return errors.New("dataset vazio retornado pela API")
			}
			return nil
		},
	}, breaker.NewMemoryStorage())

	res, err := db.Execute(
		ctx,
		func(ctx context.Context) (NPSBatch, error) {
			return NPSBatch{Score: 85, Records: 1200, Status: "active"}, nil
		},
		func(_ context.Context, cause error) (NPSBatch, error) {
			return NPSBatch{Score: 0, Records: 0, Status: "degraded"}, nil
		},
	)
	if err != nil {
		panic(err)
	}

	fmt.Printf("source=%s is_stale=%v age=%s data=%+v\n", res.Source, res.IsStale, res.Age, res.Value)
}
```

### 2. Janela Deslizante por Tempo (`WindowTypeTime`)

```go
db := breaker.MustNew(breaker.Config[[]byte]{
	Name:                 "events-api",
	WindowType:           breaker.WindowTypeTime,
	WindowDuration:       60 * time.Second,
	MinimumRequests:      10,
	FailureRateThreshold: 0.5, // Abre se >= 50% falharem nos últimos 60s
	RecoveryTimeout:      30 * time.Second,
}, nil)
```

### 3. Modo Distribuído (Redis + OpenTelemetry)

```go
import (
	"github.com/redis/go-redis/v9"

	otelobserver "github.com/jeremiasgehm/data-breaker-sdk/adapters/otel"
	redisstore "github.com/jeremiasgehm/data-breaker-sdk/adapters/redis"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
store, _ := redisstore.NewStorage(rdb, redisstore.Options{KeyPrefix: "pipeline:state:"})
cache, _ := redisstore.NewCache[NPSBatch](rdb, redisstore.CacheOptions{KeyPrefix: "pipeline:cache:"})
otelObs, _ := otelobserver.New(nil) // usa otel.GetMeterProvider()

db := breaker.MustNew(breaker.Config[NPSBatch]{
	Name:         "crm-sync",
	Cache:        cache,
	MaxStaleness: 10 * time.Minute,
	Observer:     otelObs,
}, store)
```

---

## 🧪 Testes & Benchmarks

```bash
go test -v -race -cover ./breaker ./adapters/...
go test -bench=. -benchmem ./breaker
go run ./examples
```

---

## 🆕 Novidades e Atualizações

### ✨ Criado de Novo
- **Sliding Windows (`breaker/window.go`):** suporte a janelas deslizantes por contagem (`WindowTypeCount`) e por tempo em buckets de 1 segundo (`WindowTypeTime`), além de falhas consecutivas (`WindowTypeConsecutive`).
- **Estados, Metadados de Linhagem e Erros Sentinela (`breaker/state.go`, `breaker/errors.go`):** `State` com `fmt.Stringer` e serialização JSON, `Result[T]` com `Source` (`LIVE`/`CACHE`/`FALLBACK`/`NONE`), `IsStale`, `CachedAt`, `Age` e `OriginErr`, além de erros tipados (`ErrCircuitOpen`, `ErrTooManyRequests`, `ErrDataQuality`, `ErrPanic`, `ErrCacheMiss`, `ErrCacheStale`).
- **Stale-Data Cache com Escrita Atômica e TTL (`breaker/cache.go`):** interface `CacheStore[T]` com `MemoryCache[T]` e `FileCache[T]` (escrita atômica via arquivo temporário + `os.Rename`) integrados ao `Execute` com validação de `MaxStaleness`.
- **Observabilidade Nativa (`breaker/observer.go`):** interface `Observer`, `MultiObserver`, `FuncObserver`, `SlogObserver` (`log/slog`) e `MetricsObserver` (contadores atômicos *lock-free* com exposição em formato Prometheus).
- **Adaptador Redis Distribuído (`adapters/redis/`):** `RedisStorage` com script **Lua CAS atômico** para clusters Kubernetes/multi-pod e `RedisCache[T]` compartilhado via `go-redis/v9`, com testes multi-pod em `miniredis`.
- **Adaptador OpenTelemetry (`adapters/otel/`):** `otelobserver.Observer` exportando métricas (`data_breaker.executions`, `data_breaker.state_transitions`, `data_breaker.execution.duration`, `data_breaker.cache.age`, `data_breaker.state`) e anotando *spans* ativos de trace.
- **Suíte de Testes, Benchmarks e CI (`breaker/breaker_test.go`, `.github/workflows/ci.yml`):** testes unitários, de concorrência com `-race`, cobertura e benchmarks automatizados no GitHub Actions (incluindo checagem de zero dependências externas em `./breaker`).
- **Higiene Open Source (`LICENSE`, `.gitignore`):** licença MIT e `.gitignore` padrão para Go.

### 🔄 Atualizado e Refatorado
- **Core com Go Generics e Concorrência Segura (`breaker/breaker.go`):** migração de `interface{}` para `DataBreaker[T any]`, validação de `Config[T]`, proteção contra *Thundering Herd* (`HalfOpenMaxRequests` e `HalfOpenSuccessThreshold`), **Data Quality Gate** (`Validator`), classificação seletiva de erros (`ShouldTrip`), propagação de `context.Context`, `ActionTimeout` contabilizando timeouts como falha, *panic recovery* automático e controles manuais (`ForceOpen` e `Reset`).
- **Interface `Storage` Atômica (`breaker/storage.go`):** refatorada para contrato *context-aware* baseado em `Snapshot` serializável (`Get` / `Update`), garantindo a mesma máquina de estados em `MemoryStorage` e Redis.
- **Módulo Go Importável (`go.mod`):** corrigido de `data-breaker-sdk` para `github.com/jeremiasgehm/data-breaker-sdk`, habilitando instalação direta via `go get`.
- **Exemplo Executável (`examples/main.go`) e Documentação (`README.md`):** atualizados com fluxo completo de pipeline de dados (sucesso live, falha silenciosa de qualidade de dados, abertura do circuito, stale cache e saída Prometheus).
- **Limpeza do Repositório:** removidos `breaker/strategy.go` (substituído por `breaker/cache.go`) e o arquivo temporário `nps_backup.json` da raiz.

---

## 📄 Licença

Distribuído sob a licença **MIT**. Veja [`LICENSE`](LICENSE) para mais detalhes.