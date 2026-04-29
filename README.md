# Data Circuit Breaker SDK (Go) 🛡️

[![Go Version](https://img.shields.io/badge/go-1.26+-00ADD8?style=for-the-badge&logo=go)](https://go.dev/)
[![Status](http://img.shields.io/badge/Status-Functional--MVP-green?style=for-the-badge)](#)

Este SDK implementa o padrão **Circuit Breaker** com foco específico em pipelines de **Engenharia de Dados**. Ele protege o seu ecossistema de dados contra falhas em fontes instáveis (APIs, Bancos Legados), garantindo resiliência e disponibilidade através de estratégias de fallback.

## 🚀 Por que este projeto?

Em arquiteturas de dados modernas, a falha de uma API de origem não deve derrubar o pipeline inteiro. Este projeto foi construído para demonstrar maturidade arquitetural em:
- **Resiliência:** Interrupção de chamadas a serviços fora do ar.
- **Continuidade de Negócio:** Uso de *Stale Data* (dados cacheados) como contingência.
- **Arquitetura Limpa:** Desacoplamento total entre lógica de controle e persistência de estado.

## 🏗️ Arquitetura do Sistema

O SDK é dividido em três pilares principais:

1. **The Breaker (Core):** Gerencia a máquina de estados distribuída.
2. **Storage Interface:** Abstração que permite trocar o armazenamento do estado (Memória para scripts simples, Redis para clusters Kubernetes).
3. **Observability Hooks:** Ganchos de execução para monitoramento ativo de incidentes.

## 💻 Exemplo de Implementação

```go
package main

import (
	"context"
	"data-breaker-sdk/breaker"
	"fmt"
)

func main() {
	cfg := breaker.Config{
		MaxFailures:     3,
		RecoveryTimeout: 60 * time.Second,
		OnStateChange: func(old, new breaker.State) {
			fmt.Printf("ALERTA: Circuito mudou de %v para %v\n", old, new)
		},
	}

	// Inicia com armazenamento em memória (Preparado para Redis)
	store := breaker.NewMemoryStorage()
	db := breaker.NewDataBreaker(cfg, store)

	// Execução com Fallback Estratégico
	res, err := db.Execute(context.Background(), 
		api.FetchData,           // Operação principal
		breaker.LoadFromCache,   // Contingência (Stale Data)
	)
}