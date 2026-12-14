package safemap

// DeleteIf apaga a chave só se o valor atual passar no teste, sem soltar a trava
// entre ler e apagar. Serve para "apague o cliente, se ainda for o meu".
// Fica em arquivo próprio para não divergir do safemap.go da oficial.
func (s *Map[T]) DeleteIf(k string, teste func(T) bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	if !ok || !teste(v) {
		return false
	}
	delete(s.m, k)
	return true
}
