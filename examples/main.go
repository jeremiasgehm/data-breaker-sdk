package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"data-breaker-sdk/breaker"
)

func main() {
	// 1. Definimos a configuração com o hook de observabilidade
	cfg := breaker.Config{
		MaxFailures:     2,
		RecoveryTimeout: 5 * time.Second,
		OnStateChange: func(oldState, newState breaker.State) {
			fmt.Printf("\n[OBSERVABILIDADE] Estado alterado de %v para %v às %s\n",
				stateToString(oldState), stateToString(newState), time.Now().Format("15:04:05"))
		},
	}

	// 2. IMPORTANTE: Inicializamos o Storage primeiro
	store := breaker.NewMemoryStorage()

	// 3. Criamos o Breaker passando a config e o store
	db := breaker.NewDataBreaker(cfg, store)

	// --- Simulação de uso ---

	ctx := context.Background()
	apiFail := func() (interface{}, error) {
		return nil, errors.New("falha na API de dados")
	}

	fallback := func() interface{} {
		return "Dados de Contingência"
	}

	fmt.Println("Iniciando sequências de testes...")

	for i := 1; i <= 4; i++ {
		fmt.Printf("\nExecução #%d:", i)
		res, err := db.Execute(ctx, apiFail, fallback)
		if err != nil {
			fmt.Printf(" Erro: %v | Resultado: %v\n", err, res)
		} else {
			fmt.Printf(" Sucesso! Resultado: %v\n", res)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Função auxiliar para exibir o nome do estado nos logs
func stateToString(s breaker.State) string {
	switch s {
	case breaker.StateClosed:
		return "CLOSED"
	case breaker.StateOpen:
		return "OPEN"
	case breaker.StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}