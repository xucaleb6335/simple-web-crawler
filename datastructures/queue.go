package datastructures

import "sync"

type Queue struct {
	Mux      sync.Mutex
	Elements []string
}

func (q *Queue) Enqueue(s string) {
	q.Mux.Lock()
	defer q.Mux.Unlock()

	q.Elements = append(q.Elements, s)
}

// False when empty,
func (q *Queue) Dequeue() (string, bool) {
	q.Mux.Lock()
	defer q.Mux.Unlock()

	//Can't call IsEmpty(), or there will be a deadlock
	if len(q.Elements) == 0 {
		return "", false
	}
	url := q.Elements[0]
	q.Elements = q.Elements[1:]
	return url, true
}
func (q *Queue) Size() int {
	q.Mux.Lock()
	defer q.Mux.Unlock()
	return len(q.Elements)
}
func (q *Queue) IsEmpty() bool {
	q.Mux.Lock()
	defer q.Mux.Unlock()
	return len(q.Elements) == 0
}
