package main

import (
	"bufio"
	"client/proto"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/oauth"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

const (
	defaultName = "singdile"
)

var (
	name          = flag.String("name", defaultName, "name to greet")
	A             = flag.Int("A", 1, "A plus B")
	B             = flag.Int("B", 1, "A plus B")
	scheme        = flag.String("scheme", "singdile", "scheme")
	name_resolver = flag.String("name_resolver", "resolver.singdile.space", "name resolver")
)

func main() {
	// 解析命令行传递参数
	flag.Parse()

	// 加载证书
	creds, err := credentials.NewClientTLSFromFile("certs/ca.crt", "localhost")
	if err != nil {
		log.Fatalf("failed to load CA cert: %v", err)
	}

	// 连接到server端
	addr := *scheme + ":///" + *name_resolver
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(unaryInterceptor), grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy":"round_robin"}`))
	if err != nil {
		log.Fatalf("did not connect : %v", err)
	}
	defer conn.Close()
	c := proto.NewGreeterClient(conn)
	// 执行 RPC 调用并打印输出收到的响应消息

	// rpc 远程调用

	runSayHello(c)
}

// unaryInterceptor 客户端一元拦截器
func unaryInterceptor(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var credsConfigured bool
	for _, o := range opts {
		_, ok := o.(grpc.PerRPCCredsCallOption)
		if ok {
			credsConfigured = true
			break
		}
	}
	if !credsConfigured {
		// 构造一个 oauth2.Token
		token := &oauth2.Token{
			AccessToken: "secret-token-content",
		}

		ts := oauth.TokenSource{
			TokenSource: oauth2.StaticTokenSource(token),
		}

		opts = append(opts, grpc.PerRPCCredentials(ts))
	}
	var p peer.Peer
	opts = append(opts, grpc.Peer(&p))
	start := time.Now()
	err := invoker(ctx, method, req, reply, cc, opts...)
	end := time.Now()
	serverAddr := "unknown"
	if p.Addr != nil {
		serverAddr = p.Addr.String()
	}
	fmt.Printf("RPC: %s, server: %s, start time: %s, end time: %s, err: %v\n", method, serverAddr, start.Format("Basic"), end.Format(time.RFC3339), err)
	return err
}

func runSayHello(c proto.GreeterClient) {
	names := []string{"singdile", "wpc", "mdk", "jimmy", "pinkman"}
	for i, name := range names {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		// 创建新的metadata传递,key将默认转换为小写
		md := metadata.Pairs(
			"key1", fmt.Sprintf("val%d", i),
			"key2", "val2",
			"authorization", "some-sercrte-token",
		)

		// 添加 metadata 到 context 中
		ctx = metadata.NewOutgoingContext(ctx, md)

		// 发起普通的rpc请求，并携带 metadata 信息
		var header, trailer metadata.MD // 接收 服务端传递的 信息
		r, err := c.SayHello(ctx, &proto.HelloRequest{Name: name}, grpc.Header(&header), grpc.Trailer(&trailer))
		if err != nil {
			log.Fatalf("[%d] could not greet : %v", i, err)
		}

		// 从header 中获取 location
		site, ok := header["location"]
		if ok {
			log.Printf("[%d] location from header:%v\n", i, site[0])
		}

		log.Printf("[%d] greeting : %s", i, r.GetReply())

		// 从 tailer 中获取 timestamp
		time_stamp, ok := trailer["timestamp"]
		if ok {
			log.Printf("[%d] timestamp: %v", i, time_stamp[0])
		}
	}
}

func runLotsofReplies(c proto.GreeterClient) {
	// 调用server 端的流式服务
	// 定义服务的定时context
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	stream, err := c.LotsofReplies(ctx, &proto.HelloRequest{
		Name: *name,
	})

	if err != nil {
		log.Fatalf("c.LotsofReplies failed, err: %v", err)
	}

	for {
		res, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf("c.LotsofReplies failed, err :%v", err)
		}
		log.Printf("got reply: %s\n", res.GetReply())
	}

}

// 客户端向服务端发送流式的名号数据，获取响应
func runLotsofGreetings(c proto.GreeterClient) {
	// 准备数据
	names := []string{"singdile", "wpc", "mdk", "jimmy", "pinkman"}

	// 设定超时控制
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// rpc 远程调用方法，获取用于流式的实例
	stream, err := c.LotsofGreetings(ctx)
	if err != nil {
		log.Fatalf("client.LotsofGreetings failed, err : %v", err)
	}

	// 开始发送数据
	for _, name := range names {
		req := &proto.HelloRequest{
			Name: name,
		}
		if err := stream.Send(req); err != nil {
			log.Fatalf("client.LotsofGreetings: stream.Send(%v) failed %v", req, err)
		}
	}

	// 发送完毕，接受数据
	reply, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatalf("client.LotsofGreeting failed, err : %v", err)
	}

	log.Printf("client.LotsofGreetings response: %v", reply)
}

// runBidHello 客户端rpc 调用服务端runBidHello 完成双向流式服务
func runBidHello(c proto.GreeterClient) {
	// 客户端从标准输入获取数据
	scanner := bufio.NewScanner(os.Stdin)

	// 获取用于流式传输的客户端
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := c.BidHello(ctx)
	if err != nil {
		log.Fatalf("client.BidHello failed, err : %v", err)
	}

	waitc := make(chan struct{})
	// 获取流式响应,交互返回，所以这里要先开启一个协程
	go func() {
		for {
			res, err := stream.Recv()
			if err == io.EOF {
				close(waitc)
				return
			}
			if err != nil {
				log.Fatalf("client.BidHello failed, err : %v", err)
			}
			fmt.Printf("someone: %s\n", res.GetReply())
		}
	}()

	// 发送流式数据给服务端
	for scanner.Scan() {
		data := scanner.Text()
		if data == "exit" {
			break
		}

		err := stream.Send(&proto.HelloRequest{
			Name: data,
		})

		if err != nil {
			log.Fatalf("client.BidHello failed, err : %v", err)
		}
	}
	stream.CloseSend()
	<-waitc
}
