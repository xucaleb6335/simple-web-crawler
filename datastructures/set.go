package datastructures

import "sync"

type Set struct {
	Elements map[string]bool
	Mux      sync.Mutex
}

func NewSet() *Set {
	return &Set{
		Elements: make(map[string]bool),
	}
}

func (s *Set) Add(url string) {
	s.Mux.Lock()
	defer s.Mux.Unlock()

	_, ok := s.Elements[url]
	if ok {
		return
	} else {
		s.Elements[url] = true
	}
}
func (s *Set) Contains(url string) bool {
	s.Mux.Lock()
	defer s.Mux.Unlock()

	_, ok := s.Elements[url]
	return ok
}

// Check & Insert atomically, avoiding certain race conditions
func (s *Set) AddIfAbsent(url string) bool {
	s.Mux.Lock()
	defer s.Mux.Unlock()
	_, ok := s.Elements[url]
	if ok {
		return false
	}
	s.Elements[url] = true
	return true
}
func (s *Set) Size() int {
	s.Mux.Lock()
	defer s.Mux.Unlock()

	return len(s.Elements)
}
