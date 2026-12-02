package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/happyhzr/happyrpc"
)

type Foo int

type Args struct {
	Num1 int
	Num2 int
}

func (f Foo) Sum(args Args, reply *int) error {
	*reply = args.Num1 + args.Num2
	return nil
}

func startServer(addr chan string) {
	var foo Foo
	err := happyrpc.Register(&foo)
	if err != nil {
		log.Fatal("register error:", err)
	}
	happyrpc.HandleHTTP()
	l, err := net.Listen("tcp", ":9999")
	if err != nil {
		log.Fatal("network error:", err)
	}
	log.Println("start rpc server on", l.Addr())
	addr <- l.Addr().String()
	log.Fatal(http.Serve(l, nil))
}

func main() {
	addr := make(chan string)
	go startServer(addr)
	client, err := happyrpc.DialHTTP("tcp", <-addr)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		client.Close()
	}()
	time.Sleep(time.Second)
	wg := &sync.WaitGroup{}
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			args := &Args{Num1: i, Num2: i * i}
			var reply int
			err := client.Call(ctx, "Foo.Sum", args, &reply)
			if err != nil {
				log.Fatal("call Foo.Sum error:", err)
			}
			log.Printf("%d + %d = %d", args.Num1, args.Num2, reply)
		}(i)
	}
	wg.Wait()
	time.Sleep(time.Second * 10)
}
