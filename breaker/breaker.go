package breaker

import (
	"context"
	"errors"
	"time"
)

type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

// Config define as regras de negócio e ganchos de observabilidade
type Config struct {
	MaxFailures     int
	RecoveryTimeout time.Duration
	OnStateChange   func(oldState, newState State)
}

// DataBreaker agora é apenas o "orquestrador" da estratégia
type DataBreaker struct {
	config  Config
	storage Storage
}

// NewDataBreaker inicializa o SDK com uma implementação de storage
func NewDataBreaker(cfg Config, s Storage) *DataBreaker {
	if s == nil {
		s = NewMemoryStorage()
	}
	return &DataBreaker{
		config:  cfg,
		storage: s,
	}
}

// changeState centraliza a mudança de estado e dispara notificações
func (db *DataBreaker) changeState(newState State) {
	oldState := db.storage.GetState()
	if oldState != newState {
		db.storage.SetState(newState)
		if db.config.OnStateChange != nil {
			db.config.OnStateChange(oldState, newState)
		}
	}
}

// Execute é o coração do SDK. Gerencia o fluxo de dados e falhas.
func (db *DataBreaker) Execute(ctx context.Context, action func() (interface{}, error), fallback func() interface{}) (interface{}, error) {
	// 1. Verifica transição para Half-Open baseada no tempo
	state := db.storage.GetState()
	lastErr := db.storage.GetLastError()

	if state == StateOpen && time.Since(lastErr) > db.config.RecoveryTimeout {
		db.changeState(StateHalfOpen)
		state = StateHalfOpen
	}

	// 2. Se o circuito estiver aberto, vai direto para o fallback
	if state == StateOpen {
		return fallback(), errors.New("circuit is open")
	}

	// 3. Execução assíncrona para suportar Context/Timeout
	resultChan := make(chan interface{}, 1)
	errChan := make(chan error, 1)

	go func() {
		res, err := action()
		if err != nil {
			errChan <- err
			return
		}
		resultChan <- res
	}()

	select {
	case <-ctx.Done():
		return fallback(), ctx.Err()
	case err := <-errChan:
		db.recordFailure()
		return fallback(), err
	case res := <-resultChan:
		db.recordSuccess()
		return res, nil
	}
}

func (db *DataBreaker) recordFailure() {
	db.storage.IncrementFailures()
	db.storage.SetLastError(time.Now())

	if db.storage.GetFailures() >= db.config.MaxFailures {
		db.changeState(StateOpen)
	}
}

func (db *DataBreaker) recordSuccess() {
	db.storage.ResetFailures()
	db.changeState(StateClosed)
}