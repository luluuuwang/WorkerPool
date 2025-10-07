package main

// 手撕协程池

import (
	"fmt"
	"sync"
)

// 任务类型
type Task struct{}

// 协程池结构
type WorkerPool struct {
	TaskQueue []chan Task
	wg        sync.WaitGroup
}

func NewPool(wSum, bufLen int) *WorkerPool {
	p := &WorkerPool{
		TaskQueue: make([]chan Task, wSum),
	}
	p.wg.Add(wSum)

	for i := 0; i < wSum; i++ {
		p.TaskQueue[i] = make(chan Task, bufLen)

		// 每个worker绑定自己的独立队列
		go func(id int, tchan chan Task) {
			defer p.wg.Done()
			for range tchan { // for range 会在tchan关闭后，一直把缓冲区的消息读完再退出
				fmt.Printf("[worker %d]工作ing\n", id)
			}

			fmt.Printf("[worker %d]退出]\n", id)
		}(i, p.TaskQueue[i])
	}

	return p
}

// 向第i个worker的队列提交任务，按标号i分配
func (p *WorkerPool) SubmitTo(i int, task Task) {
	p.TaskQueue[i] <- task
}

// 关闭
func (p *WorkerPool) Close() {
	for _, ch := range p.TaskQueue {
		close(ch)
	}
	
	p.wg.Wait()
}

func main() {
	pool := NewPool(3, 1)

	for i := 0; i < 20; i++ {
		id := i % 3
		pool.SubmitTo(id, Task{})
	}

	pool.Close()

	fmt.Println("全部完成")
}
