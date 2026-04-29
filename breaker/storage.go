package breaker

import (
	"sync"
	"time"
)

// Storage é a interface que permite trocar entre Memória, Redis, ou Banco de Dados
type Storage interface {
	GetState() State
	SetState(State)
	GetFailures() int
	IncrementFailures()
	ResetFailures()
	SetLastError(time.Time)
	GetLastError() time.Time
}

// MemoryStorage é a implementação padrão (o que temos hoje)
type MemoryStorage struct {
	mu        sync.RWMutex
	state     State
	failures  int
	lastError time.Time
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{state: StateClosed}
}

// Implementação dos métodos (exemplo de um deles)
func (s *MemoryStorage) GetState() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

func (s *MemoryStorage) SetState(st State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = st
}

func (s *MemoryStorage) GetFailures() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failures
}

func (s *MemoryStorage) IncrementFailures() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures++
}

func (s *MemoryStorage) ResetFailures() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = 0
}

func (s *MemoryStorage) GetLastError() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastError
}

func (s *MemoryStorage) SetLastError(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastError = t
}