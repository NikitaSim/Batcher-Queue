package batcher

import (
	"sync"
	"time"
)

// Handler — функция, вызываемая при накоплении батча.
type Handler[T any] func([]T)

// Batcher накапливает элементы и отдает их пачкой.
type Batcher[T any] struct {
	data []T
	// определить канал
	signal      chan struct{}
	closeSignal chan struct{}

	mx    sync.Mutex
	wg    sync.WaitGroup
	timer *time.Timer

	capacity int
	interval time.Duration
	handler  Handler[T]
}

// NewBatcher создает новый Batcher.
//
//   - flushSize — максимальное количество элементов в батче,
//   - interval — максимальное время ожидания перед сбросом.
//   - handler - пользовательский обработчик пачки
func NewBatcher[T any](capacity int, interval time.Duration, handler Handler[T]) *Batcher[T] {

	b := &Batcher[T]{capacity: capacity, interval: interval,
		handler: handler,

		timer:       time.NewTimer(interval),
		signal:      make(chan struct{}, 1),
		closeSignal: make(chan struct{}),
	}

	b.wg.Add(1)
	go b.loop()

	return b
}

func (b *Batcher[T]) loop() {

	defer b.wg.Done()
	for {
		select {
		case <-b.timer.C:
			b.flush()
			b.timer.Reset(b.interval)
		case <-b.signal:
			b.flush()
			if !b.timer.Stop() {
				select {
				case <-b.timer.C:
				default:
				}
			}
			b.timer.Reset(b.interval)
		case <-b.closeSignal:
			b.flush()
			return
		}

	}

}

func (b *Batcher[T]) flush() {

	b.mx.Lock()
	if len(b.data) == 0 {
		b.mx.Unlock()
		return
	}

	all := make([]T, len(b.data))
	copy(all, b.data)
	b.data = b.data[:0]
	b.mx.Unlock()

	for len(all) >= b.capacity {

		batch := make([]T, b.capacity)
		copy(batch, all[:b.capacity])
		all = all[b.capacity:]

		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.handler(batch)
		}()
	}

	if len(all) > 0 {
		batch := make([]T, len(all))
		copy(batch, all)
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.handler(batch)
		}()
	}

}

// Add добавляет элемент в батчер.
func (b *Batcher[T]) Add(items ...T) {
	if len(items) == 0 {
		return
	}

	b.mx.Lock()
	b.data = append(b.data, items...)
	stratTime := len(b.data) >= 1
	flush := len(b.data) >= b.capacity
	b.mx.Unlock()

	if flush {
		select {
		case b.signal <- struct{}{}:
		default:
		}
	} else if stratTime {
		if !b.timer.Stop() {
			select {
			case <-b.timer.C:
			default:
			}
		}
		b.timer.Reset(b.interval)
	}

}

// Close завершает батчер с сохранением оставшихся элементов.
// Ожидает завершения всех handler'ов.
func (b *Batcher[T]) Close() {
	b.closeSignal <- struct{}{}
	b.wg.Wait()

}
