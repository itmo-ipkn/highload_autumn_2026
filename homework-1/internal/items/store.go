package items

import "sync"

type Item struct {
	ID    int64   `json:"id"`
	Name  string  `json:"name"`
	Price float64 `json:"price"`
}

type Store struct {
	mu     sync.RWMutex
	lastID int64
	items  map[int64]Item
}

func NewStore() *Store {
	return &Store{items: make(map[int64]Item)}
}

func (s *Store) Create(item Item) Item {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lastID++
	item.ID = s.lastID
	s.items[item.ID] = item
	return item
}

func (s *Store) Get(id int64) (Item, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	item, ok := s.items[id]
	return item, ok
}

func (s *Store) Update(item Item) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.items[item.ID]; !ok {
		return false
	}
	s.items[item.ID] = item
	return true
}
