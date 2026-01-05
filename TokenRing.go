package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"time"
)

const (
	procDelay = 100 * time.Millisecond
	simTime   = 5 * time.Second
)

type Token struct {
	Data   string
	ToHash string 
	FromID int
	TTL    int
}

type Node struct {
	id    int
	hash  string
	total int 
	in    <-chan Token
	out   chan<- Token
	done  <-chan struct{}
	wg    *sync.WaitGroup
}

func sha2(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func (n *Node) run() {
	defer n.wg.Done()

	for {
		select {
		case <-n.done:
			return
		case t, ok := <-n.in:
			if !ok {
				return
			}

			if t.ToHash == n.hash {
				fmt.Printf("[Node %d] RECV from=%d msg=%q (ttl=%d)\n", n.id, t.FromID, t.Data, t.TTL)
				time.Sleep(procDelay)
				

				n.sendNewMsg()
				continue
			}

			t.TTL--
			if t.TTL <= 0 {
				fmt.Printf("[Node %d] DIED from=%d msg=%q\n", n.id, t.FromID, t.Data)
				time.Sleep(procDelay)
				
				// TTL истек, воскрешаем активность новым сообщением
				n.sendNewMsg()
			} else {
				fmt.Printf("[Node %d] PASS from=%d ttl=%d\n", n.id, t.FromID, t.TTL)
				
				select {
				case n.out <- t:
				case <-n.done:
					return
				}
			}
		}
	}
}

func (n *Node) sendNewMsg() {
	// Выбираем случайного получателя, кроме себя
	target := n.id
	for target == n.id {
		target = rand.IntN(n.total)
	}

	msg := Token{
		Data:   fmt.Sprintf("msg_%d_%x", n.id, rand.IntN(0xFFFF)),
		ToHash: sha2(strconv.Itoa(target)),
		FromID: n.id,
		TTL:    n.total + rand.IntN(5),
	}

	fmt.Printf("[Node %d] SEND to=%d msg=%q\n", n.id, target, msg.Data)

	select {
	case n.out <- msg:
	case <-n.done:
	}
}

func main() {
	if len(os.Args) < 2 {
		panic("Usage: go run main.go <nodes>")
	}

	count, err := strconv.Atoi(os.Args[1])
	if err != nil || count < 2 {
		panic("nodes must be >= 2")
	}

	chans := make([]chan Token, count)
	for i := range chans {
		chans[i] = make(chan Token, 1)
	}

	wg := &sync.WaitGroup{}
	done := make(chan struct{})

	fmt.Printf("--- Starting Ring with %d nodes ---\n", count)

	// Запускаем воркеры
	for i := 0; i < count; i++ {
		wg.Add(1)
		// Инициализация структуры прямо тут - так чаще делают в простых скриптах
		n := Node{
			id:    i,
			hash:  sha2(strconv.Itoa(i)),
			total: count,
			in:    chans[i],
			out:   chans[(i+1)%count], // Кольцевая связь
			done:  done,
			wg:    wg,
		}
		go n.run()
		fmt.Printf("Init Node %d: %s...\n", i, n.hash[:8])
	}

	// Даем время на старт
	time.Sleep(200 * time.Millisecond)

	startTarget := rand.IntN(count)
	// шлем в 1-й канал, но если цель 1, меняем цель, чтобы сообщение походило
	if startTarget == 1 {
		startTarget = 0 
	}
	
	initMsg := Token{
		Data:   "BOOTSTRAP",
		ToHash: sha2(strconv.Itoa(startTarget)),
		FromID: -1, 
		TTL:    count * 2,
	}

	fmt.Printf(">>> Injecting bootstrap msg to Node 1 (target %d)\n", startTarget)
	chans[1] <- initMsg

	time.Sleep(simTime)

	fmt.Println("--- Stopping ---")
	close(done)
	wg.Wait()
}